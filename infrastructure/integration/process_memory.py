"""Linux process telemetry without command arguments or secrets; stdlib only."""
import json
import os
from pathlib import Path


def main():
    result=[]
    for directory in Path('/proc').iterdir():
        if not directory.name.isdigit() or int(directory.name)==os.getpid():
            continue
        try:
            command=(directory/'comm').read_text().strip()
            if not (command.startswith('java') or command.startswith('python')):
                continue
            values={}
            for line in (directory/'status').read_text().splitlines():
                if line.startswith(('VmRSS:', 'VmHWM:')):
                    key,value,*_=line.split()
                    values[key.rstrip(':')]=int(value)*1024
            result.append(dict(pid=int(directory.name),kind='java' if command.startswith('java') else 'python',**values))
        except (FileNotFoundError,ProcessLookupError,PermissionError):
            continue
    print(json.dumps(result))


if __name__=='__main__':
    main()
