package io.github.estacyl.http;

import java.io.*;
import java.net.URI;
import java.nio.ByteBuffer;
import java.nio.charset.StandardCharsets;
import java.nio.file.*;
import java.time.Duration;
import java.util.*;
import java.util.concurrent.atomic.AtomicInteger;

/** Dependency-free smoke suite: run with checks/core.sh. */
public final class CoreChecks {
    private static int count;
    private static void ok(boolean b) { if(!b) throw new AssertionError("Check "+(count+1)); count++; }
    interface Action { void run() throws Exception; }
    private static void fails(Class<? extends Exception> expected,Action a) throws Exception {
        try { a.run(); throw new AssertionError("Expected "+expected); }
        catch(Exception e) { if(!expected.isInstance(e)) throw e; count++; }
    }
    static byte[] read(InputStream in) throws IOException {
        try(InputStream src=in; ByteArrayOutputStream out=new ByteArrayOutputStream()) {
            byte[] b=new byte[17]; int n; while((n=src.read(b))!=-1) out.write(b,0,n); return out.toByteArray();
        }
    }
    public static void main(String[] args) throws Exception {
        URI uri=URI.create("https://example.org/");
        for(String method:Arrays.asList("GET","POST","PUT","PATCH","DELETE","HEAD","OPTIONS","TRACE","PROPFIND","PURGE"))
            ok(method.equals(HttpRequest.newBuilder(uri).method(method,HttpRequest.BodyPublishers.noBody()).build().method()));
        fails(IllegalArgumentException.class,()->HttpRequest.newBuilder(uri).method("CONNECT"));
        fails(IllegalArgumentException.class,()->HttpRequest.newBuilder(uri).header("X","a\r\nb"));
        fails(IllegalArgumentException.class,()->HttpRequest.newBuilder(uri).header("Content-Length","10"));
        fails(IllegalArgumentException.class,()->HttpRequest.newBuilder(uri).TRACE().header("Cookie","a").build());
        HttpRequest.Builder builder=HttpRequest.newBuilder(uri).header("X","a").header("x","b");
        HttpRequest r=builder.build(); builder.setHeader("X","changed");
        ok(r.headers().allValues("X").equals(Arrays.asList("a","b")));
        ok(r.headers().firstValue("x").get().equals("a"));
        ok(!r.headers().firstValue("missing").isPresent());
        fails(UnsupportedOperationException.class,()->r.headers().get("X").add("c"));
        ok(builder.copy().header("Y","z").build().headers().containsKey("y"));
        ok(!builder.build().headers().containsKey("Y"));
        ok(!r.bodyPublisherOptional().isPresent());
        AtomicInteger opened=new AtomicInteger(),closed=new AtomicInteger();
        MultipartBody multi=MultipartBody.newBuilder().text("name","gnose").part("data","data.txt","text/plain",
            HttpRequest.BodyPublishers.ofInputStream(()->{ opened.incrementAndGet(); return new ByteArrayInputStream(new byte[]{65,66}) {
                public void close() { closed.incrementAndGet(); }
            }; })).build();
        InputStream multipart=multi.openStream(); ok(opened.get()==0);
        String data=new String(read(multipart),StandardCharsets.UTF_8);
        String boundary=multi.contentType().split("boundary=")[1];
        ok(data.startsWith("--"+boundary+"\r\n")); ok(data.endsWith("--"+boundary+"--\r\n"));
        ok(data.contains("name=\"name\"")); ok(data.contains("\r\n\r\ngnose\r\n"));
        ok(data.contains("filename=\"data.txt\"")); ok(data.contains("\r\n\r\nAB\r\n"));
        ok(opened.get()==1&&closed.get()==1); ok(Arrays.equals(read(multi.openStream()),data.getBytes(StandardCharsets.UTF_8)));
        ok(opened.get()==2&&closed.get()==2);
        fails(IllegalArgumentException.class,()->MultipartBody.newBuilder().text("bad\r\nname","v"));
        ok(HttpRequest.newBuilder(uri).method("POST").multipart(multi).build().headers().firstValue("content-type").get().equals(multi.contentType()));
        AtomicInteger abort=new AtomicInteger(),release=new AtomicInteger();
        BoundedBodyStream stream=new BoundedBodyStream(new ByteArrayInputStream(new byte[]{1,2,3}),release::incrementAndGet,abort::incrementAndGet,3);
        ok(Arrays.equals(read(stream),new byte[]{1,2,3})); ok(abort.get()==0&&release.get()==1);
        stream=new BoundedBodyStream(new ByteArrayInputStream(new byte[]{1,2,3}),release::incrementAndGet,abort::incrementAndGet,2);
        final BoundedBodyStream limited=stream; fails(IOException.class,()->read(limited)); ok(abort.get()==1&&release.get()==2);
        stream=new BoundedBodyStream(new ByteArrayInputStream(new byte[]{1,2,3}),release::incrementAndGet,abort::incrementAndGet,3);
        ok(stream.read()==1); stream.close(); stream.close(); ok(abort.get()==2&&release.get()==3);
        RetryPolicy policy=RetryPolicy.transientStatuses(3,Duration.ZERO);
        ok(policy.shouldRetry(r,503,false,1)); ok(!policy.shouldRetry(r,503,true,1)); ok(!policy.shouldRetry(r,503,false,3));
        ok(!policy.shouldRetry(HttpRequest.newBuilder(uri).POST(HttpRequest.BodyPublishers.noBody()).build(),503,false,1));
        ok(!policy.shouldRetry(r,401,false,1)); ok(!RetryPolicy.none().shouldRetry(r,503,false,1));
        fails(IllegalArgumentException.class,()->RetryPolicy.transientStatuses(6,Duration.ZERO));
        Path file=Files.createTempFile("estacyl-check",".txt");
        try {
            HttpResponse.BodyHandlers.ofFile(file).apply(new byte[]{65,66}); ok(Arrays.equals(Files.readAllBytes(file),new byte[]{65,66}));
            HttpResponse.StreamHandler<Path> handler=(HttpResponse.StreamHandler<Path>)HttpResponse.BodyHandlers.ofFile(file);
            fails(IOException.class,()->handler.read(new InputStream(){ public int read() throws IOException { throw new IOException("failed"); } }));
            ok(Arrays.equals(Files.readAllBytes(file),new byte[]{65,66}));
        } finally { Files.deleteIfExists(file); }

        // 0.4.0 pure-JDK public API checks
        HttpRequest h2Req=HttpRequest.newBuilder(uri).version(HttpClient.Version.HTTP_2).expectContinue(true).header("Authorization","Bearer tok").build();
        ok(h2Req.version().get()==HttpClient.Version.HTTP_2);
        ok(h2Req.expectContinue());
        ok(!h2Req.toString().contains("tok"));
        ok(!h2Req.headers().toString().contains("tok"));
        HttpRequest filtered=HttpRequest.newBuilder(h2Req,(k,v)->!"Authorization".equalsIgnoreCase(k)).build();
        ok(!filtered.headers().containsKey("Authorization"));
        HttpHeaders hA=HttpHeaders.of(Collections.singletonMap("X-Key",Collections.singletonList("v")),(k,v)->true);
        HttpHeaders hB=HttpHeaders.of(Collections.singletonMap("x-key",Collections.singletonList("v")),(k,v)->true);
        ok(hA.equals(hB)&&hA.hashCode()==hB.hashCode());
        ok(new HttpConnectTimeoutException("timeout") instanceof HttpTimeoutException);
        ok(new HttpTimeoutException("timeout") instanceof IOException);
        ok(HttpRequest.BodyPublishers.ofByteArray(new byte[]{1,2,3,4},1,2).contentLength()==2);
        ok(Arrays.equals(read(HttpRequest.BodyPublishers.concat(
                HttpRequest.BodyPublishers.ofString("ab"),HttpRequest.BodyPublishers.ofString("cd")).openStream()),
                "abcd".getBytes(StandardCharsets.UTF_8)));
        ok(HttpResponse.BodyHandlers.replacing("ok").apply(new byte[]{1}).equals("ok"));
        ok(WebSocket.NORMAL_CLOSURE==1000);
        ok(HttpClient.Builder.NO_PROXY.select(uri).get(0)==java.net.Proxy.NO_PROXY);

        System.out.println(count+" core checks passed");
    }
}
