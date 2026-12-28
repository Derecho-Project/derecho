#pragma once
#ifndef PERSIST_NO_LOG_IMPL_HPP
#define PERSIST_NO_LOG_IMPL_HPP

#include <derecho/config.h>
#include "../PersistNoLog.hpp"

#define _NOLOG_OBJECT_DIR_ ((storageType == ST_MEM) ? getPersRamdiskPath().c_str() : getPersFilePath().c_str())
#define _NOLOG_OBJECT_NAME_ ((object_name == nullptr) ? typeid(ObjectType).name() : object_name)

namespace persistent {

template <typename ObjectType, StorageType storageType>
void saveNoLogObjectInFile(
        ObjectType& obj,
        const char* object_name) {
    char filepath[256];
    char tmpfilepath[260];

    // 0 - create dir
    checkOrCreateDir(std::string(_NOLOG_OBJECT_DIR_));
    // 1 - get object file name
    sprintf(filepath, "%s/%d-%s-nolog", _NOLOG_OBJECT_DIR_, storageType, _NOLOG_OBJECT_NAME_);
    sprintf(tmpfilepath, "%s.tmp", filepath);
    // 2 - serialize
    auto size = mutils::bytes_size(obj);
    auto buf = std::make_unique<uint8_t[]>(size);
    mutils::to_bytes(obj, buf.get());
    replacePersistentFile(tmpfilepath, filepath, buf.get(), size);
}

template <typename ObjectType, StorageType storageType>
std::unique_ptr<ObjectType> loadNoLogObjectFromFile(
        const char* object_name,
        mutils::DeserializationManager* dm) {
    char filepath[256];

    // 0 - get object file name
    sprintf(filepath, "%s/%d-%s-nolog", _NOLOG_OBJECT_DIR_, storageType, _NOLOG_OBJECT_NAME_);

    // 0.5 - object file
    if(derecho::getConfBoolean(derecho::Conf::PERS_RESET)) {
        if(fs::exists(filepath)) {
            if(!fs::remove(filepath)) {
                dbg_error(PersistLogger::get(), "{} loadNoLogObjectFromFile failed to remove file {}.", _NOLOG_OBJECT_NAME_, filepath);
                throw persistent_file_error("Failed to remove file.", errno);
            }
        }
    }

    // 1 - load file
    checkOrCreateDir(std::string(_NOLOG_OBJECT_DIR_));
    if(!checkRegularFile(filepath)) {
        return std::unique_ptr<ObjectType>{};
    }
    int fd = open(filepath, O_RDONLY);
    struct stat stat_buf;
    if(fd == -1 || (fstat(fd, &stat_buf) != 0)) {
        throw persistent_file_error("Failed to read file.", errno);
    }

    uint8_t* buf = new uint8_t[stat_buf.st_size];
    if(!buf) {
        close(fd);
        throw persistent_file_error("Failed to allocate memory for reading file.", errno);
    }
    if(read(fd, buf, stat_buf.st_size) != stat_buf.st_size) {
        close(fd);
        throw persistent_file_error("Failed to read file.", errno);
    }
    close(fd);

    // 2 - deserialize
    std::unique_ptr<ObjectType> ret = mutils::from_bytes<ObjectType>(dm, buf);
    delete[] buf;

    return ret;
}
}  // namespace persistent

#endif  //PERSIST_NO_LOG_IMPL_HPP
