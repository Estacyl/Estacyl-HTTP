package io.github.estacyl.http;
import com.sun.net.httpserver.HttpServer;
import org.junit.*;
import static org.junit.Assert.*;
import java.io.*;
import java.net.*;
import java.nio.charset.StandardCharsets;
import java.time.Duration;
import java.util.Arrays;
import java.util.concurrent.*;
import java.util.concurrent.atomic.AtomicInteger;
import java.nio.file.*;

public class TransportTest {
    private HttpServer server;
    private HttpClient client;
    private URI base;
    private ExecutorService serverExecutor;
    private final CountDownLatch headersSent=new CountDownLatch(1), releaseBody=new CountDownLatch(1);
    private final AtomicInteger retryCount=new AtomicInteger();
    @Before public void start() throws IOException {
        server=HttpServer.create(new InetSocketAddress("127.0.0.1",0),0);
        server.createContext("/echo",e->{
            ByteArrayOutputStream b=new ByteArrayOutputStream(); byte[] buf=new byte[1024]; int n;
            try(InputStream in=e.getRequestBody()) { while((n=in.read(buf))!=-1) b.write(buf,0,n); }
            byte[] bytes=(e.getRequestMethod()+":"+new String(b.toByteArray(),StandardCharsets.UTF_8)).getBytes(StandardCharsets.UTF_8);
            e.getResponseHeaders().add("X-Method",e.getRequestMethod());
            if("HEAD".equals(e.getRequestMethod())) e.sendResponseHeaders(200,-1);
            else { e.sendResponseHeaders(200,bytes.length); e.getResponseBody().write(bytes); }
            e.close();
        });
        server.createContext("/error",e->{ byte[] b="error".getBytes(StandardCharsets.UTF_8); e.sendResponseHeaders(403,b.length); e.getResponseBody().write(b); e.close(); });
        server.createContext("/redirect",e->{e.getResponseHeaders().add("Location","/echo");e.sendResponseHeaders(302,-1);e.close();});
        server.createContext("/large",e->{e.sendResponseHeaders(200,0);e.getResponseBody().write(new byte[4096]);e.close();});
        server.createContext("/slow",e->{
            e.sendResponseHeaders(200,0); e.getResponseBody().write(65); e.getResponseBody().flush(); headersSent.countDown();
            try { releaseBody.await(10,TimeUnit.SECONDS); e.getResponseBody().write(66); }
            catch(InterruptedException ex) { Thread.currentThread().interrupt(); }
            finally { e.close(); }
        });
        server.createContext("/retry",e->{ int status=retryCount.incrementAndGet()==1?503:200; e.sendResponseHeaders(status,-1); e.close(); });
        server.createContext("/cookie",e->{
            String cookie=e.getRequestHeaders().getFirst("Cookie");
            e.getResponseHeaders().add("Set-Cookie","session=example; Path=/");
            byte[] data=(cookie==null?"none":cookie).getBytes(StandardCharsets.UTF_8);
            e.sendResponseHeaders(200,data.length); e.getResponseBody().write(data); e.close();
        });
        serverExecutor=Executors.newCachedThreadPool(); server.setExecutor(serverExecutor);
        server.start(); base=URI.create("http://127.0.0.1:"+server.getAddress().getPort());
        client=HttpClient.newBuilder().allowPlainHttp(true).maxResponseBytes(1024).build();
    }
    @After public void stop() throws IOException { try { if(client!=null) client.close(); } finally { releaseBody.countDown(); if(server!=null) server.stop(0); if(serverExecutor!=null) serverExecutor.shutdownNow(); } }
    private HttpRequest.Builder echo() { return HttpRequest.newBuilder(base.resolve("/echo")); }
    @Test public void methodsAndBodies() throws IOException {
        for(String method:Arrays.asList("GET","HEAD","POST","PUT","PATCH","DELETE","OPTIONS","TRACE","PROPFIND","PURGE")) {
            HttpRequest r=echo().method(method).build();
            HttpResponse<String> response=client.send(r,HttpResponse.BodyHandlers.ofString());
            assertEquals(200,response.statusCode()); assertEquals(method,response.header("x-method"));
            assertEquals("HEAD".equals(method)?"":method+":",response.body());
        }
        HttpResponse<String> response=client.send(echo().PATCH(HttpRequest.BodyPublishers.ofString("gnose")).build(),HttpResponse.BodyHandlers.ofString());
        assertEquals("PATCH:gnose",response.body());
    }
    @Test public void streamingUpload() throws IOException {
        HttpRequest request=echo().POST(HttpRequest.BodyPublishers.ofInputStream(()->new ByteArrayInputStream(new byte[]{65,66}))).build();
        assertEquals("POST:AB",client.send(request,HttpResponse.BodyHandlers.ofString()).body());
    }
    @Test public void asynchronous() throws Exception { assertEquals("GET:",client.sendAsync(echo().GET().build(),HttpResponse.BodyHandlers.ofString()).get(5,TimeUnit.SECONDS).body()); }
    @Test public void errorBody() throws IOException { HttpResponse<byte[]> r=client.execute(HttpRequest.newBuilder(base.resolve("/error")).build()); assertEquals(403,r.status()); assertEquals("error",r.utf8()); }
    @Test public void redirectsOff() throws IOException { assertEquals(302,client.execute(HttpRequest.newBuilder(base.resolve("/redirect")).build()).status()); }
    @Test(expected=IOException.class) public void responseLimit() throws IOException { client.execute(HttpRequest.newBuilder(base.resolve("/large")).build()); }
    @Test(expected=IOException.class) public void plainHttpOff() throws IOException { try(HttpClient secure=HttpClient.newHttpClient()) { secure.execute(echo().build()); } }
    @Test(expected=IOException.class) public void closedClient() throws IOException { client.close(); client.execute(echo().build()); }

    @Test public void responseStreamBeforeCompleteBody() throws Exception {
        CompletableFuture<HttpResponse<InputStream>> future=client.sendAsync(HttpRequest.newBuilder(base.resolve("/slow")).build(),HttpResponse.BodyHandlers.ofInputStream());
        try(InputStream stream=future.get(3,TimeUnit.SECONDS).body()) {
            assertEquals(65,stream.read()); releaseBody.countDown(); assertEquals(66,stream.read()); assertEquals(-1,stream.read());
        } finally { releaseBody.countDown(); }
    }
    @Test public void streamLimit() throws Exception {
        try(InputStream stream=client.send(HttpRequest.newBuilder(base.resolve("/large")).build(),HttpResponse.BodyHandlers.ofInputStream()).body()) {
            try { byte[] buf=new byte[256]; while(stream.read(buf)!=-1) {} fail("Expected size limit"); }
            catch(IOException expected) { assertTrue(expected.getMessage().contains("limit")); }
        }
    }
    @Test public void cancelInFlight() throws Exception {
        CompletableFuture<HttpResponse<String>> f=client.sendAsync(HttpRequest.newBuilder(base.resolve("/slow")).build(),HttpResponse.BodyHandlers.ofString());
        assertTrue(headersSent.await(3,TimeUnit.SECONDS));
        assertTrue(f.cancel(true)); assertTrue(f.isCancelled());
        releaseBody.countDown();
        assertEquals("GET:",client.send(echo().build(),HttpResponse.BodyHandlers.ofString()).body());
    }
    @Test public void retryTransientStatus() throws Exception {
        try(HttpClient retry=HttpClient.newBuilder().allowPlainHttp(true).retryPolicy(RetryPolicy.transientStatuses(2,Duration.ZERO)).build()) {
            assertEquals(200,retry.execute(HttpRequest.newBuilder(base.resolve("/retry")).build()).status());
            assertEquals(2,retryCount.get());
        }
    }
    @Test public void cookiesOptIn() throws Exception {
        HttpRequest request=HttpRequest.newBuilder(base.resolve("/cookie")).build();
        assertEquals("none",client.send(request,HttpResponse.BodyHandlers.ofString()).body());
        assertEquals("none",client.send(request,HttpResponse.BodyHandlers.ofString()).body());
        try(HttpClient c=HttpClient.newBuilder().allowPlainHttp(true).enableCookies(true).build()) {
            assertEquals("none",c.send(request,HttpResponse.BodyHandlers.ofString()).body());
            assertTrue(c.send(request,HttpResponse.BodyHandlers.ofString()).body().contains("session=example"));
        }
    }
    @Test public void multipartAndInterceptors() throws Exception {
        AtomicInteger observed=new AtomicInteger();
        try(HttpClient c=HttpClient.newBuilder().allowPlainHttp(true).interceptor(new HttpInterceptor() {
            @Override public void onResponse(HttpRequest r,int status,java.util.Map<String,java.util.List<String>> h) { observed.incrementAndGet(); }
        }).build()) {
            MultipartBody m=MultipartBody.newBuilder().text("name","gnose").build();
            String body=c.send(echo().method("POST").multipart(m).build(),HttpResponse.BodyHandlers.ofString()).body();
            assertTrue(body.contains("name=\"name\"")); assertTrue(body.contains("gnose")); assertEquals(1,observed.get());
        }
    }
}
