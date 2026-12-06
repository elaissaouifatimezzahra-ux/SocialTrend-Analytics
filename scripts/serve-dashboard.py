"""Local static production dashboard; no Node process required during consultation."""
from functools import partial
from http.server import SimpleHTTPRequestHandler,ThreadingHTTPServer
from pathlib import Path
import signal
import threading

ROOT=Path(__file__).resolve().parents[1]/'frontend/dist'


class Handler(SimpleHTTPRequestHandler):
    def list_directory(self,path):self.send_error(403,'Directory listing disabled')
    def end_headers(self):
        self.send_header('X-Content-Type-Options','nosniff')
        self.send_header('Referrer-Policy','no-referrer')
        self.send_header('Cache-Control','no-cache')
        self.send_header('Content-Security-Policy',"default-src 'self'; script-src 'self'; style-src 'self' 'unsafe-inline'; connect-src http://127.0.0.1:18000; img-src 'self' data:; font-src 'self'; frame-ancestors 'none'; base-uri 'self'")
        super().end_headers()
    def log_message(self,*args):pass


if __name__=='__main__':
    if not (ROOT/'index.html').exists():raise RuntimeError('Build the dashboard before starting')
    server=ThreadingHTTPServer(('127.0.0.1',15173),partial(Handler,directory=str(ROOT)))
    server.daemon_threads=True
    def stop(*args):threading.Thread(target=server.shutdown,daemon=True).start()
    signal.signal(signal.SIGTERM,stop);signal.signal(signal.SIGINT,stop)
    try:server.serve_forever(poll_interval=.25)
    finally:server.server_close()
