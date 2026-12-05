"""Targeted regression: PID 1 can stop the fixed relay without SIGKILL."""
import importlib.util
from pathlib import Path
import signal
import threading
import unittest
from unittest.mock import patch

path=Path(__file__).resolve().parents[2]/'infrastructure/mongodb/tcp_proxy.py'
spec=importlib.util.spec_from_file_location('mongo_relay_shutdown',path)
relay=importlib.util.module_from_spec(spec)
spec.loader.exec_module(relay)


class RelayShutdownTests(unittest.TestCase):
    def test_sigterm_requests_shutdown_from_another_thread(self):
        handlers={}; stopped=threading.Event(); shutdown_threads=[]
        main_thread=threading.get_ident()

        class FakeServer:
            def __init__(self,*args): pass
            def __enter__(self): return self
            def __exit__(self,*args): return False
            def shutdown(self):
                shutdown_threads.append(threading.get_ident());stopped.set()
            def serve_forever(self,**kwargs):
                handlers[signal.SIGTERM](signal.SIGTERM,None)
                self_ok=stopped.wait(2)
                if not self_ok: raise RuntimeError('Relay shutdown deadlocked')

        with patch.object(relay,'Server',FakeServer),patch.object(relay.signal,'signal',side_effect=lambda sig,fn:handlers.__setitem__(sig,fn)):
            relay.main()
        self.assertIn(signal.SIGINT,handlers)
        self.assertNotEqual(shutdown_threads,[main_thread])
        self.assertEqual(len(shutdown_threads),1)


if __name__=='__main__': unittest.main()
