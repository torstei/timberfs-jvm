# Supervised FIFO intake (systemd)

The socket-activated log-intake units live in the **timberfs** repo under `packaging/`
(`timberfs-log@.socket` + `timberfs-log@.service`, plus a tmpfiles.d entry for `/run/timberfs`)
and ship in the timberfs `.deb`. See the "Supervised FIFO" notes in the timberfs README:
<https://github.com/torstei/timberfs>.

Enable an intake and point a producer at its FIFO:

```sh
systemctl enable --now timberfs-log@app.socket   # then write /run/timberfs/app.pipe
```

A JVM producer using `timberfs-jvm` just orders after the socket (so the FIFO exists when it
opens it) and points the writer at the FIFO path:

```ini
# myapp.service
[Unit]
Wants=timberfs-log@app.socket
After=timberfs-log@app.socket
```

```scala
val writer = TimberfsWriter.fifo(java.nio.file.Path.of("/run/timberfs/app.pipe"))
```
