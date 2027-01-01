"""Run: eggdrop --interface rsgi --rsgi-version 2.0 rsgi2_app:app"""


async def app(scope, protocol):
    if scope.path == "/echo":
        protocol.write_bytes(200, [("content-type", "application/octet-stream")],
                             await protocol.read())
    elif scope.path == "/stream":
        writer = protocol.writer(200, [("content-type", "text/plain")])
        await writer.write_str("Hello ")
        await writer.write_bytes(b"from EggDrop\n")
    else:
        protocol.write_str(200, [("content-type", "text/plain")], "RSGI 2.0 HTTP preview\n")
