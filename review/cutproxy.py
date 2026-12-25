# Forwards to Elasticsearch. While the flag file exists, cuts the next answer to a PUT /_doc/ or POST /_bulk in half and closes the connection.
import http.server, http.client, os, sys, socket
FLAG=sys.argv[2]
class H(http.server.BaseHTTPRequestHandler):
    protocol_version='HTTP/1.1'
    def go(self):
        n=int(self.headers.get('content-length') or 0); body=self.rfile.read(n) if n else None
        if self.headers.get('transfer-encoding','')=='chunked':
            body=b''
            while True:
                l=int(self.rfile.readline().strip(),16); d=self.rfile.read(l); self.rfile.readline()
                if not l: break
                body+=d
        c=http.client.HTTPConnection('localhost',int(sys.argv[1]))
        c.request(self.command,self.path,body,{k:v for k,v in self.headers.items() if k.lower() not in('host','transfer-encoding','content-length','accept-encoding')})
        r=c.getresponse(); data=r.read()
        cut=os.path.exists(FLAG) and self.command in('PUT','POST') and ('/_doc/' in self.path or '_bulk' in self.path)
        self.send_response_only(r.status)
        for k,v in r.getheaders():
            if k.lower() not in('content-length','transfer-encoding'): self.send_header(k,v)
        self.send_header('content-length',str(len(data))); self.end_headers()
        if cut:
            os.remove(FLAG); self.wfile.write(data[:len(data)//2]); self.wfile.flush(); self.connection.shutdown(socket.SHUT_RDWR); self.close_connection=True; return
        if self.command!='HEAD': self.wfile.write(data)
    do_GET=do_PUT=do_POST=do_DELETE=do_HEAD=go
    def log_message(self,*a): pass
http.server.ThreadingHTTPServer(('127.0.0.1',19303),H).serve_forever()
