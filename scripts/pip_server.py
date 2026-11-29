# -*- coding: utf-8 -*-
import ctypes
from ctypes import wintypes
import json
import time

kernel32 = ctypes.WinDLL("kernel32", use_last_error=True)

PIPE_NAME             = r"\\.\pipe\qmt_bridge"
PIPE_ACCESS_DUPLEX    = 0x00000003
PIPE_TYPE_MESSAGE     = 0x00000004
PIPE_READMODE_MESSAGE = 0x00000002
PIPE_WAIT             = 0x00000000
INVALID_HANDLE_VALUE  = ctypes.c_void_p(-1).value
ERROR_PIPE_CONNECTED  = 535

# 声明 64 位安全的参数与返回类型，防止句柄截断
kernel32.CreateNamedPipeW.argtypes = [
    wintypes.LPCWSTR, wintypes.DWORD, wintypes.DWORD, wintypes.DWORD,
    wintypes.DWORD, wintypes.DWORD, wintypes.DWORD, wintypes.LPVOID
]
kernel32.CreateNamedPipeW.restype = wintypes.HANDLE

kernel32.ConnectNamedPipe.argtypes = [wintypes.HANDLE, wintypes.LPVOID]
kernel32.ConnectNamedPipe.restype  = wintypes.BOOL

kernel32.ReadFile.argtypes = [
    wintypes.HANDLE, wintypes.LPVOID, wintypes.DWORD,
    ctypes.POINTER(wintypes.DWORD), wintypes.LPVOID
]
kernel32.ReadFile.restype = wintypes.BOOL

kernel32.WriteFile.argtypes = [
    wintypes.HANDLE, wintypes.LPCVOID, wintypes.DWORD,
    ctypes.POINTER(wintypes.DWORD), wintypes.LPVOID
]
kernel32.WriteFile.restype = wintypes.BOOL

kernel32.CloseHandle.argtypes = [wintypes.HANDLE]
kernel32.CloseHandle.restype  = wintypes.BOOL


def run_server():
    seq = 0
    while True:
        pipe = kernel32.CreateNamedPipeW(
            PIPE_NAME,
            PIPE_ACCESS_DUPLEX,
            PIPE_TYPE_MESSAGE | PIPE_READMODE_MESSAGE | PIPE_WAIT,
            1, 65536, 65536, 0, None
        )
        if pipe == INVALID_HANDLE_VALUE:
            print(f"[Server] 创建管道失败，错误码: {ctypes.get_last_error()}")
            time.sleep(2)
            continue

        print(f"[Server] 管道已就绪 ({PIPE_NAME})，等待 QMT 连入...")
        connected = kernel32.ConnectNamedPipe(pipe, None)
        if not connected and ctypes.get_last_error() != ERROR_PIPE_CONNECTED:
            print(f"[Server] 等待连接失败，错误码: {ctypes.get_last_error()}")
            kernel32.CloseHandle(pipe)
            continue

        print("[Server] QMT 已连接！")
        try:
            while True:
                seq += 1
                t0 = time.perf_counter()
                req = json.dumps({"id": seq, "fn": "ping", "ts": time.time()}).encode("utf-8")

                written = wintypes.DWORD(0)
                ok = kernel32.WriteFile(pipe, req, len(req), ctypes.byref(written), None)
                if not ok:
                    print(f"[Server] 写入失败，QMT 可能已断开，错误码: {ctypes.get_last_error()}")
                    break

                buf = ctypes.create_string_buffer(65536)
                read_bytes = wintypes.DWORD(0)
                ok = kernel32.ReadFile(pipe, buf, 65536, ctypes.byref(read_bytes), None)
                if not ok or read_bytes.value == 0:
                    print(f"[Server] 读取失败，QMT 可能已断开，错误码: {ctypes.get_last_error()}")
                    break

                rtt_ms = (time.perf_counter() - t0) * 1000
                resp_str = buf.raw[:read_bytes.value].decode("utf-8", errors="replace")
                print(f"[Server] 收到回复 ({rtt_ms:.2f} ms): {resp_str}")
                time.sleep(2)
        finally:
            kernel32.CloseHandle(pipe)
            print("[Server] 句柄已关闭，准备重建管道...\n")


if __name__ == "__main__":
    run_server()