package io.github.estacyl.http;
import org.junit.Test;
import static org.junit.Assert.*;
import java.net.URI;
import java.io.*;
import java.nio.charset.StandardCharsets;
import java.nio.file.*;
import java.time.Duration;
import java.util.*;

public class ApiTest {
    private static final URI URI_VALUE=URI.create("https://example.org/resource");
    private static HttpRequest.Builder request() { return HttpRequest.newBuilder(URI_VALUE); }
    @Test public void methods() {
        for(String method:Arrays.asList("GET","HEAD","POST","PUT","PATCH","DELETE","OPTIONS","TRACE","PROPFIND","PURGE"))
            assertEquals(method,request().method(method,HttpRequest.BodyPublishers.noBody()).build().method());
    }
    @Test(expected=IllegalArgumentException.class) public void connectRestricted() { request().method("CONNECT"); }
    @Test(expected=IllegalArgumentException.class) public void invalidMethod() { request().method("GET\r\n"); }
    @Test(expected=IllegalArgumentException.class) public void headerInjection() { request().header("X-Example","a\r\nb"); }
    @Test(expected=IllegalArgumentException.class) public void framingHeader() { request().header("Content-Length","99"); }
    @Test(expected=IllegalArgumentException.class) public void credentialsInUri() { HttpRequest.newBuilder(URI.create("https://a:b@example.org/")); }
    @Test(expected=IllegalArgumentException.class) public void traceCredentials() { request().TRACE().header("Cookie","secret").build(); }
    @Test(expected=IllegalArgumentException.class) public void zeroTimeout() { request().timeout(Duration.ZERO); }
    @Test public void headersImmutableAndCaseInsensitive() {
        HttpRequest.Builder b=request().header("X-Value","a").header("x-value","b");
        HttpRequest r=b.build(); b.setHeader("X-Value","changed");
        assertEquals(Arrays.asList("a","b"),r.headers().get("X-VALUE"));
        try { r.headers().get("x-value").add("c"); fail(); } catch(UnsupportedOperationException expected) {}
    }
    @Test public void bodyImmutable() throws IOException {
        byte[] value={65,66}; HttpRequest.BodyPublisher p=HttpRequest.BodyPublishers.ofByteArray(value); value[0]=0;
        assertEquals(2,p.contentLength()); try(InputStream in=p.openStream()) { assertEquals(65,in.read()); }
    }
    @Test public void form() throws IOException {
        HttpRequest r=request().method("POST").form(Collections.singletonMap("name","a b&ç")).build();
        try(InputStream in=r.bodyPublisher().openStream()) { byte[] b=new byte[(int)r.bodyPublisher().contentLength()]; new DataInputStream(in).readFully(b); assertEquals("name=a+b%26%C3%A7",new String(b,StandardCharsets.UTF_8)); }
    }
    @Test public void fileAndResponseHandlers() throws IOException {
        Path p=Files.createTempFile("estacyl-test",".txt");
        try {
            byte[] data="gnose".getBytes(StandardCharsets.UTF_8);
            assertEquals(p,HttpResponse.BodyHandlers.ofFile(p).apply(data));
            assertEquals(data.length,HttpRequest.BodyPublishers.ofFile(p).contentLength());
            assertEquals("gnose",HttpResponse.BodyHandlers.ofString().apply(data));
            assertNull(HttpResponse.BodyHandlers.discarding().apply(data));
        } finally { Files.deleteIfExists(p); }
    }
}
