"""watsonx.data dynamic-spark runner.

Upload once to a bucket every Spark engine can read. The app submits jobs with
this file as the application and the user's code as the first argument
(gzip + base64), so the code travels in the API request itself.

Remaining arguments are passed to the user code as sys.argv[1:].
"""
import base64
import gzip
import sys

if len(sys.argv) < 2:
    sys.exit("runner.py: expected the encoded code as the first argument")

source = gzip.decompress(base64.b64decode(sys.argv[1])).decode("utf-8")
sys.argv = [sys.argv[0]] + sys.argv[2:]
exec(compile(source, "<editor>", "exec"), {"__name__": "__main__"})
