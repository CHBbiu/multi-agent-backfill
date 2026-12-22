"""Run a Windows command inside a job that owns its process tree."""
from __future__ import annotations

import ctypes
import os
import subprocess
import tempfile
import time
from contextlib import contextmanager
from ctypes import wintypes

if os.name == 'nt':
    import _winapi
    import msvcrt


CREATE_SUSPENDED = 0x00000004
JOB_OBJECT_LIMIT_KILL_ON_JOB_CLOSE = 0x00002000
JOB_OBJECT_BASIC_ACCOUNTING_INFORMATION = 1
JOB_OBJECT_EXTENDED_LIMIT_INFORMATION = 9
TERMINATION_GRACE = 5


class _BasicLimit(ctypes.Structure):
    _fields_ = [('per_process_time', ctypes.c_longlong), ('per_job_time', ctypes.c_longlong),
                ('flags', wintypes.DWORD), ('minimum_working_set', ctypes.c_size_t),
                ('maximum_working_set', ctypes.c_size_t), ('active_process_limit', wintypes.DWORD),
                ('affinity', ctypes.c_size_t), ('priority_class', wintypes.DWORD),
                ('scheduling_class', wintypes.DWORD)]


class _ExtendedLimit(ctypes.Structure):
    _fields_ = [('basic', _BasicLimit), ('io_counters', ctypes.c_ulonglong * 6),
                ('process_memory_limit', ctypes.c_size_t), ('job_memory_limit', ctypes.c_size_t),
                ('peak_process_memory', ctypes.c_size_t), ('peak_job_memory', ctypes.c_size_t)]


class _Accounting(ctypes.Structure):
    _fields_ = [('total_user_time', ctypes.c_longlong), ('total_kernel_time', ctypes.c_longlong),
                ('period_user_time', ctypes.c_longlong), ('period_kernel_time', ctypes.c_longlong),
                ('total_page_faults', wintypes.DWORD), ('total_processes', wintypes.DWORD),
                ('active_processes', wintypes.DWORD), ('terminated_processes', wintypes.DWORD)]


def _function(name, result, *args):
    function = getattr(ctypes.WinDLL('kernel32', use_last_error=True), name)
    function.argtypes = args
    function.restype = result
    return function


if os.name == 'nt':
    _create_job = _function('CreateJobObjectW', wintypes.HANDLE, wintypes.LPVOID, wintypes.LPCWSTR)
    _set_job = _function('SetInformationJobObject', wintypes.BOOL, wintypes.HANDLE, ctypes.c_int,
                         wintypes.LPVOID, wintypes.DWORD)
    _query_job = _function('QueryInformationJobObject', wintypes.BOOL, wintypes.HANDLE, ctypes.c_int,
                           wintypes.LPVOID, wintypes.DWORD, ctypes.POINTER(wintypes.DWORD))
    _assign_process = _function('AssignProcessToJobObject', wintypes.BOOL, wintypes.HANDLE, wintypes.HANDLE)
    _terminate_job = _function('TerminateJobObject', wintypes.BOOL, wintypes.HANDLE, wintypes.UINT)
    _resume_thread = _function('ResumeThread', wintypes.DWORD, wintypes.HANDLE)


def _require(success):
    if not success:
        raise ctypes.WinError(ctypes.get_last_error())


@contextmanager
def _suspended_process(command, cwd, env, streams):
    process = _winapi.GetCurrentProcess()
    inherited = {}
    try:
        for stream in streams:
            fd = stream.fileno()
            if fd not in inherited:
                inherited[fd] = _winapi.DuplicateHandle(process, msvcrt.get_osfhandle(fd), process, 0,
                                                        True, _winapi.DUPLICATE_SAME_ACCESS)
        startup = subprocess.STARTUPINFO(dwFlags=_winapi.STARTF_USESTDHANDLES,
                                         lpAttributeList={'handle_list': list(inherited.values())})
        startup.hStdInput, startup.hStdOutput, startup.hStdError = [inherited[s.fileno()] for s in streams]
        child, thread, _, _ = _winapi.CreateProcess(command[0], subprocess.list2cmdline(command), None, None,
                                                   True, subprocess.CREATE_NO_WINDOW | CREATE_SUSPENDED,
                                                   env, str(cwd), startup)
    finally:
        for handle in inherited.values():
            _winapi.CloseHandle(handle)
    try:
        yield child, thread
    finally:
        _winapi.CloseHandle(thread)
        _winapi.CloseHandle(child)


def _job_empty(job, deadline):
    accounting = _Accounting()
    while True:
        _require(_query_job(job, JOB_OBJECT_BASIC_ACCOUNTING_INFORMATION, ctypes.byref(accounting),
                            ctypes.sizeof(accounting), None))
        if not accounting.active_processes:
            return True
        remaining = deadline - time.monotonic()
        if remaining <= 0:
            return False
        time.sleep(min(0.025, remaining))


class ProcessTree:
    # Callers may persist stop proof only after run has returned or raised and stopped is true.
    def __init__(self):
        self.stopped = True

    def run(self, command, *, cwd, env=None, input=b'', stdout=None, timeout):
        if os.name != 'nt':
            raise OSError('Windows process tree ownership is required')
        if not self.stopped:
            raise OSError('Previous process tree stop is unconfirmed')
        deadline = time.monotonic() + timeout
        with tempfile.TemporaryFile() as stdin, tempfile.TemporaryFile() as capture, open(os.devnull, 'wb') as null:
            stdin.write(input)
            stdin.seek(0)
            if stdout is None:
                streams = stdin, capture, null
            else:
                stdout.flush()
                streams = stdin, stdout, stdout
            rc = self._run(command, cwd, env, streams, deadline, timeout)
            capture.seek(0)
            return subprocess.CompletedProcess(command, rc, capture.read() if stdout is None else None)

    def _run(self, command, cwd, env, streams, deadline, timeout):
        job = _create_job(None, None)
        _require(job)
        assigned = False
        try:
            limits = _ExtendedLimit()
            limits.basic.flags = JOB_OBJECT_LIMIT_KILL_ON_JOB_CLOSE
            _require(_set_job(job, JOB_OBJECT_EXTENDED_LIMIT_INFORMATION, ctypes.byref(limits), ctypes.sizeof(limits)))
            with _suspended_process(command, cwd, env, streams) as (child, thread):
                self.stopped = False
                assigned = bool(_assign_process(job, child))
                if not assigned:
                    error = ctypes.WinError(ctypes.get_last_error())
                    _winapi.TerminateProcess(child, 1)
                    self.stopped = _winapi.WaitForSingleObject(child, TERMINATION_GRACE * 1000) == _winapi.WAIT_OBJECT_0
                    raise error
                remaining = deadline - time.monotonic()
                if remaining <= 0:
                    raise subprocess.TimeoutExpired(command, timeout)
                _require(_resume_thread(thread) == 1)
                if _winapi.WaitForSingleObject(child, int(remaining * 1000)) != _winapi.WAIT_OBJECT_0:
                    raise subprocess.TimeoutExpired(command, timeout)
                rc = _winapi.GetExitCodeProcess(child)
            self.stopped = _job_empty(job, deadline)
            if not self.stopped:
                raise subprocess.TimeoutExpired(command, timeout)
            return rc
        finally:
            try:
                if assigned and not self.stopped:
                    _require(_terminate_job(job, 1))
                    self.stopped = _job_empty(job, time.monotonic() + TERMINATION_GRACE)
            finally:
                _winapi.CloseHandle(job)
