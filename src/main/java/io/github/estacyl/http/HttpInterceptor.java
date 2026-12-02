package io.github.estacyl.http;

import java.io.IOException;
import java.util.List;
import java.util.Map;

/** Thread-safe application hook. Request hook runs once; response hook sees the final response headers. */
public interface HttpInterceptor {
    default HttpRequest onRequest(HttpRequest request) throws IOException { return request; }
    default void onResponse(HttpRequest request,int status,Map<String,List<String>> headers) throws IOException {}
}
