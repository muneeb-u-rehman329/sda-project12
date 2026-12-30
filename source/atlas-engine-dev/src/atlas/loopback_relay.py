"""Host-local TCP relay to Atlas's internal bridge. No Docker API or public listener."""
import socket, socketserver, select, os, ipaddress
target=str(ipaddress.IPv4Address(os.environ["ATLAS_RELAY_TARGET"]))
port=19821
class Handler(socketserver.BaseRequestHandler):
    def handle(self):
        with socket.create_connection((target,port),timeout=5) as upstream:
            peers={self.request:upstream,upstream:self.request}
            while True:
                readable,_,_=select.select(list(peers),[],[],90)
                if not readable:return
                for s in readable:
                    b=s.recv(65536)
                    if not b:return
                    peers[s].sendall(b)
class Server(socketserver.ThreadingTCPServer):
    allow_reuse_address=True
    daemon_threads=True
    request_queue_size=8
    def process_request(self,request,client_address):
        if not slots.acquire(False):request.close();return
        try:super().process_request(request,client_address)
        except BaseException:slots.release();raise
    def process_request_thread(self,*args):
        try:super().process_request_thread(*args)
        finally:slots.release()
import threading
slots=threading.BoundedSemaphore(8)
with Server(("127.0.0.1",port),Handler) as server:server.serve_forever()
