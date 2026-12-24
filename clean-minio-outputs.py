import json
import sys

from minio import Minio

cfg = json.load(open(sys.argv[1]))["object"]["minio"]
client = Minio(f"localhost:{cfg['mapped_port']}", access_key=cfg["access_key"],
               secret_key=cfg["secret_key"], secure=False)
total = 0
for bucket in client.list_buckets():
    for obj in client.list_objects(bucket.name, recursive=False):
        prefix = obj.object_name
        if not prefix.rstrip("/").endswith("-output"):
            continue
        names = [o.object_name for o in client.list_objects(bucket.name, prefix=prefix,
                                                            recursive=True)]
        for err in client.remove_objects(bucket.name, names):
            print("error", err)
        total += len(names)
print("removed objects:", total)
