from http.server import BaseHTTPRequestHandler, ThreadingHTTPServer
from pathlib import Path
from urllib.parse import unquote, urlparse
import hashlib

ROOT = Path('/data')
ROOT.mkdir(parents=True, exist_ok=True)

class Handler(BaseHTTPRequestHandler):
    def log_message(self, fmt, *args):
        pass

    def parts(self):
        path = unquote(urlparse(self.path).path).strip('/')
        if not path:
            return None, None
        bucket, sep, key = path.partition('/')
        return bucket, key if sep else None

    def body(self):
        length = int(self.headers.get('Content-Length', '0'))
        return self.rfile.read(length) if length else b''

    def do_HEAD(self):
        bucket, key = self.parts()
        if bucket and key is None:
            path = ROOT / bucket
            self.send_response(200 if path.is_dir() else 404); self.end_headers(); return
        path = ROOT / bucket / key
        if bucket and key and path.is_file():
            data = path.read_bytes()
            self.send_response(200)
            self.send_header('Content-Length', str(len(data)))
            self.send_header('ETag', '"%s"' % hashlib.md5(data).hexdigest())
            self.end_headers()
        else:
            self.send_response(404); self.end_headers()

    def do_PUT(self):
        bucket, key = self.parts()
        if not bucket:
            self.send_response(400); self.end_headers(); return
        if key is None:
            (ROOT / bucket).mkdir(parents=True, exist_ok=True)
            self.send_response(200); self.end_headers(); return
        path = ROOT / bucket / key
        if self.headers.get('If-None-Match') == '*' and path.is_file():
            self.send_response(412); self.end_headers(); return
        data = self.body()
        path.parent.mkdir(parents=True, exist_ok=True)
        tmp = path.with_suffix(path.suffix + '.tmp')
        tmp.write_bytes(data)
        tmp.replace(path)
        self.send_response(200)
        self.send_header('ETag', '"%s"' % hashlib.md5(data).hexdigest())
        self.end_headers()

    def do_GET(self):
        bucket, key = self.parts()
        if bucket and key:
            path = ROOT / bucket / key
            if path.is_file():
                data = path.read_bytes()
                self.send_response(200)
                self.send_header('Content-Length', str(len(data)))
                self.send_header('ETag', '"%s"' % hashlib.md5(data).hexdigest())
                self.end_headers(); self.wfile.write(data)
                return
        elif bucket:
            folder = ROOT / bucket
            if folder.is_dir():
                items=[]
                for path in folder.rglob('*'):
                    if path.is_file():
                        name=path.relative_to(folder).as_posix()
                        size=path.stat().st_size
                        items.append(f'<Contents><Key>{name}</Key><Size>{size}</Size></Contents>')
                xml=('<?xml version="1.0" encoding="UTF-8"?><ListBucketResult><Name>%s</Name>%s</ListBucketResult>' % (bucket,''.join(items))).encode()
                self.send_response(200); self.send_header('Content-Type','application/xml'); self.send_header('Content-Length',str(len(xml))); self.end_headers(); self.wfile.write(xml); return
        self.send_response(404); self.end_headers()

    def do_DELETE(self):
        bucket, key = self.parts()
        if bucket and key:
            path = ROOT / bucket / key
            if path.is_file(): path.unlink()
        self.send_response(204); self.end_headers()

if __name__ == '__main__':
    ThreadingHTTPServer(('0.0.0.0',9000),Handler).serve_forever()
