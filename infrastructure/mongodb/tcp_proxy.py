"""Optional localhost admin relay; fixed upstream, bounded clients, no traffic logs."""
import select
import socket
import socketserver
import threading
import signal

SLOTS = threading.BoundedSemaphore(8)


class Handler(socketserver.BaseRequestHandler):
    def handle(self):
        if not SLOTS.acquire(blocking=False):
            return
        try:
            with socket.create_connection(('mongodb', 27017), timeout=5) as upstream:
                sockets = [self.request, upstream]
                while sockets:
                    ready, _, _ = select.select(sockets, [], [], 300)
                    if not ready:
                        return
                    for source in ready:
                        data = source.recv(65536)
                        target = upstream if source is self.request else self.request
                        if not data:
                            target.shutdown(socket.SHUT_WR)
                            sockets.remove(source)
                        else:
                            target.sendall(data)
        except (OSError, TimeoutError):
            pass  # Do not log MongoDB wire payloads or credential-bearing traffic.
        finally:
            SLOTS.release()


class Server(socketserver.ThreadingTCPServer):
    allow_reuse_address = True
    daemon_threads = True


def main():
    with Server(('0.0.0.0', 27018), Handler) as server:
        def request_stop(_signal, _frame):
            # shutdown must run outside the thread executing serve_forever.
            threading.Thread(target=server.shutdown, daemon=True).start()
        signal.signal(signal.SIGTERM, request_stop)
        signal.signal(signal.SIGINT, request_stop)
        server.serve_forever(poll_interval=0.2)


if __name__ == '__main__':
    main()
