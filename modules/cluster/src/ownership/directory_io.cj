/*
 * CActor Cluster.Ownership - 目录服务的本地文件工具
 *
 * 目录服务自己持有授权状态文件，为什么不直接用 cactor_persistence 的落盘工具：
 * 持久化模块的落盘函数是包内私有的，跨包要用就得把它提升为公开 API（扩大持久化门面）。
 * 目录状态只需要"单进程写、原子替换、能读回"这三点，本地实现更小，
 * 也不让集群层依赖持久化层的内部实现细节。
 */
package cactor_cluster.ownership

import std.fs.*

// POSIX rename(2)：目标存在时原子替换。std.fs.rename(overwrite: true) 会先删目标再改名，
// 留下"路径不存在"的窗口：读者 exists 后 open 会 ENOENT。
foreign func rename(oldpath: CString, newpath: CString): Int32

/** 去掉首尾空白（空格、Tab、回车、换行） */
func trimAscii(s: String): String {
    var start = 0
    var end = s.size
    while (start < end && isBlank(s[start])) { start++ }
    while (end > start && isBlank(s[end - 1])) { end-- }
    s[start..end]
}

func isBlank(b: UInt8): Bool {
    b == 32u8 || b == 9u8 || b == 13u8 || b == 10u8
}

/** 目录不存在时创建（已存在不报错） */
func ensureDirectoryExists(path: String): Unit {
    if (!exists(path)) {
        try {
            Directory.create(path, recursive: true)
        } catch (e: Exception) {
            if (!exists(path)) {
                throw e
            }
        }
    }
}

/** 原子替换写：临时文件 → rename 覆盖（目标始终存在旧版本或新版本，不会读到半个文件） */
func writeFileAtomic(path: String, content: Array<UInt8>): Unit {
    let tmp = "${path}.tmp"
    let f = File(tmp, OpenMode.Write)
    try {
        f.write(content)
        f.flush()
    } finally {
        f.close()
    }
    let a = unsafe { LibC.mallocCString(tmp) }
    let b = unsafe { LibC.mallocCString(path) }
    try {
        if (unsafe { rename(a, b) } != 0) {
            // std.fs 的 IOException 未导出给本包使用，这里抛通用异常：调用方只关心"写失败"
            throw Exception("原子替换失败：${tmp} -> ${path}")
        }
    } finally {
        unsafe {
            LibC.free(a)
            LibC.free(b)
        }
    }
}
