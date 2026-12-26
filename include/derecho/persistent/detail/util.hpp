#pragma once
#ifndef PERSISTENT_UTIL_HPP
#define PERSISTENT_UTIL_HPP

#include <derecho/config.h>
#include "../PersistException.hpp"
#include <derecho/conf/conf.hpp>
#include <errno.h>
#include <fcntl.h>
#include <string>
#include <sys/stat.h>
#include <sys/types.h>
#include <unistd.h>

#define MAX(a, b) \
    ({ __typeof__ (a) _a = (a); \
    __typeof__ (b) _b = (b); \
   _a > _b ? _a : _b; })

#define MIN(a, b) \
    ({ __typeof__ (a) _a = (a); \
    __typeof__ (b) _b = (b); \
   _a < _b ? _a : _b; })

#define HIGH__int128(x) (*((uint64_t*)((uint64_t)(&(x)) + 8)))
#define LOW__int128(x) (*((uint64_t*)&(x)))

//Persistent folder:
// #define DEFAULT_FILE_PERSIST_PATH (".plog")
// #define DEFAULT_RAMDISK_PATH ("/dev/shm/volatile_t")
inline std::string getPersRamdiskPath() {
    std::string path = derecho::getConfString(derecho::Conf::PERS_RAMDISK_PATH);
    std::stringstream pid_ss;
    pid_ss << getpid();
    return path + pid_ss.str();
}

inline std::string getPersFilePath() {
    return std::string(derecho::getConfString(derecho::Conf::PERS_FILE_PATH));
}

inline void syncPersistentParent(const std::string& path) {
    const auto slash = path.find_last_of('/');
    const auto parent = slash == std::string::npos ? "." : path.substr(0, slash ? slash : 1);
    int fd = open(parent.c_str(), O_RDONLY | O_DIRECTORY | O_CLOEXEC);
    if(fd < 0) throw persistent::persistent_file_error("Open persistent directory", errno);
    int error = fsync(fd) ? errno : 0;
    if(close(fd) && !error) error = errno;
    if(error) throw persistent::persistent_file_error("Sync persistent directory", error);
}

void replacePersistentFile(const std::string& temp, const std::string& path,
                           const void* data, size_t size);

// verify the existence of a folder
// Check if directory exists or not. Create it on absence.
// return error if creating failed
inline void checkOrCreateDir(const std::string& dirPath) {
    struct stat sb;
    if(stat(dirPath.c_str(), &sb) == 0) {
        if(!S_ISDIR(sb.st_mode)) {
            throw persistent::persistent_exception("Invalid path: " + dirPath);
        }
    } else {
        // create it
        if(mkdir(dirPath.c_str(), 0700) != 0) {
            throw persistent::persistent_file_error("Failed to create path.", errno);
        }
        syncPersistentParent(dirPath.substr(0, dirPath.find_last_not_of('/') + 1));
    }
}

// verify the existence of a regular file
inline bool checkRegularFile(const std::string& file) {
    struct stat sb;
    bool bRet = true;

    if(stat(file.c_str(), &sb) == 0) {
        if(!S_ISREG(sb.st_mode)) {
            throw persistent::persistent_exception("Invalid file: " + file);
        }
    } else {
        bRet = false;
    }
    return bRet;
}

// verify the existence of a sparse file
// Check if directory exists or not. Create it on absence.
// return error if creating failed
inline bool checkOrCreateFileWithSize(const std::string& file, uint64_t size) {
    bool bCreate = false;
    int fd;

    bCreate = !checkRegularFile(file);

    fd = open(file.c_str(), O_RDWR | O_CREAT, S_IWUSR | S_IRUSR | S_IRGRP | S_IWGRP | S_IROTH);
    if(fd < 0) {
        throw persistent::persistent_file_error("Failed to create file.", errno);
    }

    if(ftruncate(fd, size) != 0) {
        throw persistent::persistent_file_error("Failed to truncate file.", errno);
    }
    close(fd);
    return bCreate;
}

#endif  //UTIL_PERSISTENT_HPP
