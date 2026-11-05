"""Production runtime publication helper + actual RLI files/process locks.

PG clock, sleep and interrupt-entry plumbing is adapted for this component
test. This is neither a database crash nor a power-loss acceptance test.
"""
import ctypes
import errno
import fcntl
import os
from pathlib import Path
import shutil
import subprocess
import tempfile
import time
import unittest
from test_raft_local_incarnation import Identity, Record, raw_uuid

ROOT = Path(__file__).resolve().parents[1]


class RuntimePublicationTest(unittest.TestCase):
    @classmethod
    def setUpClass(cls):
        cls.build = tempfile.TemporaryDirectory(prefix='rli-runtime-build-')
        source = (ROOT/'src/raft_consensus.c').read_text()
        begin = source.index('static int\nraft_local_incarnation_publish(')
        end = source.index('\nDatum\npg_raft_group_bootstrap_allocated', begin)
        wrapper = Path(cls.build.name)/'runtime.c'
        wrapper.write_text('''#define _DEFAULT_SOURCE
#include <stdint.h>
#include <errno.h>
#include <time.h>
#include <unistd.h>
#include "raft_local_incarnation.h"
typedef uint64_t uint64;
typedef uint32_t uint32;
typedef int64_t TimestampTz;
static const char *DataDir;
static unsigned interrupts;
#define CHECK_FOR_INTERRUPTS() (++interrupts)
static TimestampTz GetCurrentTimestamp(void) {
 struct timespec t; clock_gettime(CLOCK_MONOTONIC,&t);
 return (TimestampTz)t.tv_sec*1000000+t.tv_nsec/1000;
}
static int TimestampDifferenceExceeds(TimestampTz a,TimestampTz b,int ms) {
 return b-a >= (TimestampTz)ms*1000;
}
static void pg_usleep(long us) { usleep(us); }
''' + source[begin:end] + '''
int publish(const char *dir,const RliIdentity *id,uint64 incarnation,
 uint32 state,uint64 index,const unsigned char request[16],RliRecord *out) {
 DataDir=dir; interrupts=0;
 return raft_local_incarnation_publish(id,991,992,incarnation,state,0,
                                       index,2,request,out);
}
unsigned interrupt_calls(void) { return interrupts; }
''')
        so = Path(cls.build.name)/'runtime.so'
        subprocess.run([shutil.which('cc') or 'cc','-std=c11','-Wall','-Wextra',
                        '-Werror','-shared','-fPIC','-I',str(ROOT/'include'),
                        str(wrapper),str(ROOT/'src/raft_local_incarnation.c'),
                        '-o',str(so)],check=True,capture_output=True,text=True)
        cls.lib = ctypes.CDLL(str(so),use_errno=True)
        cls.lib.rli_create.argtypes = [ctypes.c_char_p,ctypes.POINTER(Identity)]
        cls.lib.publish.argtypes = [ctypes.c_char_p,ctypes.POINTER(Identity),
                                   ctypes.c_uint64,ctypes.c_uint32,ctypes.c_uint64,
                                   ctypes.c_void_p,ctypes.POINTER(Record)]
        cls.lib.rli_get.argtypes = [ctypes.c_char_p,ctypes.POINTER(Identity),
                                   ctypes.c_uint64,ctypes.POINTER(Record)]

    @classmethod
    def tearDownClass(cls):
        cls.build.cleanup()

    def setUp(self):
        self.temp = tempfile.TemporaryDirectory(prefix='rli-runtime-case-')
        self.addCleanup(self.temp.cleanup)
        self.path = Path(self.temp.name)
        self.dirname = os.fsencode(self.path)
        self.identity = Identity(123456789,47,raw_uuid('51f02f06-5dad-4aa5-91ec-280ff6499f33'))
        self.request = raw_uuid('11111111-1111-4111-8111-111111111111')
        self.assertEqual(self.lib.rli_create(self.dirname,ctypes.byref(self.identity)),0)

    def publish(self, incarnation=0, state=3, index=10):
        row = Record(); row.group_id = 777
        rc = self.lib.publish(self.dirname,ctypes.byref(self.identity),incarnation,
                              state,index,self.request,ctypes.byref(row))
        return rc,ctypes.get_errno(),row

    def holder(self, seconds):
        read,write = os.pipe()
        child = os.fork()
        if child == 0:
            os.close(read)
            with (self.path/'pg_raft_local_incarnation.lock').open('r+b') as f:
                fcntl.lockf(f,fcntl.LOCK_SH)
                os.write(write,b'1');os.close(write);time.sleep(seconds)
            os._exit(0)
        os.close(write)
        self.assertEqual(os.read(read,1),b'1');os.close(read)
        return child

    def test_staging_waits_then_publishes_and_exact_retry_is_immutable(self):
        child = self.holder(.2)
        try:
            rc,_,row = self.publish()
            self.assertEqual((rc,row.state,row.sequence),(0,3,1))
            self.assertGreater(self.lib.interrupt_calls(),1)
        finally:
            self.assertEqual(os.waitpid(child,0)[1],0)
        original = (self.path/'pg_raft_local_incarnation.history').read_bytes()
        self.assertEqual(self.publish()[0],0)
        self.assertEqual((self.path/'pg_raft_local_incarnation.history').read_bytes(),original)
        recovered = Record()
        self.assertEqual(self.lib.rli_get(self.dirname,ctypes.byref(self.identity),991,ctypes.byref(recovered)),1)
        self.assertEqual((recovered.state,recovered.sequence),(3,1))

    def test_activation_waits_but_persistent_contention_has_no_ack_or_mutation(self):
        self.assertEqual(self.publish()[0],0)
        self.request = raw_uuid('22222222-2222-4222-8222-222222222222')
        original = (self.path/'pg_raft_local_incarnation.history').read_bytes()
        child = self.holder(2.6)
        try:
            started = time.monotonic();rc,error,row = self.publish(1,1)
            elapsed = time.monotonic()-started
            self.assertEqual((rc,error,row.group_id),(-1,errno.EAGAIN,777))
            self.assertGreaterEqual(elapsed,1.95)
            self.assertLess(elapsed,2.5)
            self.assertEqual((self.path/'pg_raft_local_incarnation.history').read_bytes(),original)
        finally:
            self.assertEqual(os.waitpid(child,0)[1],0)
        child = self.holder(.2)
        try:
            rc,_,row = self.publish(1,1)
            self.assertEqual((rc,row.state,row.sequence),(0,1,2))
            self.assertGreater(self.lib.interrupt_calls(),1)
        finally:
            self.assertEqual(os.waitpid(child,0)[1],0)

    def test_missing_witness_is_not_retried_or_recreated(self):
        witness = self.path/'pg_raft_local_incarnation.witness'
        witness.unlink()
        rc,_,row = self.publish()
        self.assertEqual((rc,row.group_id),(-1,777))
        self.assertEqual(self.lib.interrupt_calls(),1)
        self.assertFalse(witness.exists())


if __name__=='__main__':
    unittest.main()
