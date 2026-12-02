package io.github.estacyl.http;

import java.io.*;
import java.util.Objects;

/** Owns the underlying response; aborts on partial consumption or a size violation. */
final class BoundedBodyStream extends InputStream {
    private final InputStream input;
    private final Closeable response;
    private final Runnable abort;
    private long remaining;
    private boolean closed, eof;
    BoundedBodyStream(InputStream input, Closeable response, Runnable abort, long limit) {
        this.input=Objects.requireNonNull(input); this.response=response; this.abort=abort; this.remaining=limit;
    }
    @Override public int read() throws IOException {
        byte[] one=new byte[1]; int n=read(one,0,1); return n<0?-1:one[0]&255;
    }
    @Override public int read(byte[] b,int off,int len) throws IOException {
        Objects.requireNonNull(b);
        if(off<0||len<0||len>b.length-off) throw new IndexOutOfBoundsException();
        if(len==0) return 0;
        if(eof) return -1;
        if(closed) throw new IOException("Response stream closed");
        try {
            int n=input.read(b,off,(int)Math.min((long)len,remaining==Long.MAX_VALUE?remaining:remaining+1));
            if(n<0) { eof=true; close(); return -1; }
            if(n>remaining) throw new IOException("Response exceeds configured limit");
            remaining-=n; return n;
        } catch(IOException|RuntimeException e) {
            try { close(); } catch(IOException|RuntimeException cleanup) { e.addSuppressed(cleanup); }
            throw e;
        }
    }
    @Override public void close() throws IOException {
        if(closed) return;
        closed=true;
        try { if(!eof) abort.run(); }
        finally { try { input.close(); } finally { response.close(); } }
    }
}
