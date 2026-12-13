# dispatch-lib/job-watch.ps1 — Zero-polling Win32 Nested Job Object orphan process detector.
# Attaches the current launcher process to a fresh nested Job Object WITHOUT KILL_ON_JOB_CLOSE.
# Any child/grandchild spawned afterwards inherits the Job automatically at kernel level.
# On exit, querying the Job returns any still-alive descendant PIDs without killing them.

if (-not ('BkJobWatch' -as [type])) {
    Add-Type -TypeDefinition @"
using System;
using System.Collections.Generic;
using System.Runtime.InteropServices;

public static class BkJobWatch {
    private const int JobObjectBasicProcessIdList = 3;
    private const int ERROR_MORE_DATA = 234;

    [DllImport("kernel32.dll", CharSet = CharSet.Unicode, SetLastError = true)]
    private static extern IntPtr CreateJobObjectW(IntPtr lpJobAttributes, string lpName);

    [DllImport("kernel32.dll", SetLastError = true)]
    private static extern bool AssignProcessToJobObject(IntPtr hJob, IntPtr hProcess);

    [DllImport("kernel32.dll", SetLastError = true)]
    private static extern bool QueryInformationJobObject(
        IntPtr hJob,
        int JobObjectInfoClass,
        IntPtr lpJobObjectInfo,
        uint cbJobObjectInfoLength,
        out uint lpReturnLength
    );

    [DllImport("kernel32.dll", SetLastError = true)]
    private static extern bool CloseHandle(IntPtr hObject);

    [DllImport("kernel32.dll")]
    private static extern IntPtr GetCurrentProcess();

    public static IntPtr AttachSelf(out int lastError) {
        lastError = 0;
        IntPtr hJob = CreateJobObjectW(IntPtr.Zero, null);
        if (hJob == IntPtr.Zero) {
            lastError = Marshal.GetLastWin32Error();
            return IntPtr.Zero;
        }
        if (!AssignProcessToJobObject(hJob, GetCurrentProcess())) {
            lastError = Marshal.GetLastWin32Error();
            CloseHandle(hJob);
            return IntPtr.Zero;
        }
        return hJob;
    }

    public static int[] QueryPids(IntPtr hJob, int excludePid) {
        int ignored;
        return QueryPidsEx(hJob, excludePid, out ignored);
    }

    // Same contract as QueryPids, but reports the Win32 error code when the query
    // failed (0 = success, including a legitimately empty job).
    public static int[] QueryPidsEx(IntPtr hJob, int excludePid, out int errorCode) {
        errorCode = 0;
        if (hJob == IntPtr.Zero) {
            errorCode = 6; // ERROR_INVALID_HANDLE
            return new int[0];
        }
        int capacity = 64;
        for (int attempt = 0; attempt < 4; attempt++) {
            int headerSize = 8; // uint NumberOfAssignedProcesses + uint NumberOfProcessIdsInList
            int bufSize = headerSize + capacity * IntPtr.Size;
            IntPtr buf = Marshal.AllocHGlobal(bufSize);
            try {
                uint retLen = 0;
                bool ok = QueryInformationJobObject(hJob, JobObjectBasicProcessIdList, buf, (uint)bufSize, out retLen);
                int err = Marshal.GetLastWin32Error();
                if (!ok && err == ERROR_MORE_DATA) {
                    int total = Marshal.ReadInt32(buf, 0);
                    capacity = Math.Max(capacity * 2, total + 16);
                    continue;
                }
                if (!ok) {
                    errorCode = err;
                    return new int[0];
                }
                int count = Marshal.ReadInt32(buf, 4);
                var pids = new List<int>(count);
                for (int i = 0; i < count; i++) {
                    long pidVal = IntPtr.Size == 8
                        ? Marshal.ReadInt64(buf, headerSize + i * 8)
                        : Marshal.ReadInt32(buf, headerSize + i * 4);
                    int pid = (int)pidVal;
                    if (pid > 0 && pid != excludePid) {
                        pids.Add(pid);
                    }
                }
                return pids.ToArray();
            } finally {
                Marshal.FreeHGlobal(buf);
            }
        }
        // Buffer growth never satisfied the query: report ERROR_MORE_DATA semantics.
        errorCode = ERROR_MORE_DATA;
        return new int[0];
    }

    public static void Detach(IntPtr hJob) {
        if (hJob != IntPtr.Zero) {
            CloseHandle(hJob);
        }
    }
}
"@
}

function Start-BkJobWatch {
    $err = 0
    $handle = [BkJobWatch]::AttachSelf([ref]$err)
    return [pscustomobject]@{
        Handle = $handle
        Error  = $err
        Active = ($handle -ne [IntPtr]::Zero)
    }
}

function Complete-BkJobWatch {
    param(
        [Parameter(Mandatory)]$JobState
    )
    if (-not $JobState -or -not $JobState.Active) {
        return @()
    }
    try {
        $queryError = 0
        $pids = [BkJobWatch]::QueryPidsEx($JobState.Handle, $PID, [ref]$queryError)
        if ($queryError -ne 0) {
            Write-Warning ("job-watch: QueryInformationJobObject failed (win32=$queryError); orphan process list may be incomplete")
            return @()
        }
        if (-not $pids -or $pids.Count -eq 0) {
            return @()
        }
        $details = @()
        foreach ($p in $pids) {
            $name = 'unknown'
            $cmd = ''
            try {
                $cim = Get-CimInstance -ClassName Win32_Process -Filter "ProcessId=$p" -ErrorAction SilentlyContinue
                if ($cim) {
                    $name = $cim.Name
                    $cmd = if ($cim.CommandLine) { $cim.CommandLine.Trim() } else { '' }
                } else {
                    # Process exited between QueryPids and Get-CimInstance; skip it
                    continue
                }
            } catch {
                $proc = Get-Process -Id $p -ErrorAction SilentlyContinue
                if (-not $proc) { continue }
                $name = $proc.ProcessName
            }
            if ($cmd.Length -gt 180) { $cmd = $cmd.Substring(0, 177) + '...' }
            $details += [pscustomobject]@{
                Pid  = $p
                Name = $name
                Cmd  = $cmd
            }
        }
        return $details
    } finally {
        [BkJobWatch]::Detach($JobState.Handle)
    }
}
