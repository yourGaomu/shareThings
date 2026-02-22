package com.zhangzc.sharethingcountimpl.mapper;

import com.zhangzc.sharethingcountimpl.pojo.domain.FsFollow;
import com.baomidou.mybatisplus.core.mapper.BaseMapper;
import org.apache.ibatis.annotations.Param;

/**
* @author 吃饭
* @description 针对表【fs_follow(关注)】的数据库操作Mapper
* @createDate 2025-11-27 21:51:36
* @Entity generator.domain.FsFollow
*/
public interface FsFollowMapper extends BaseMapper<FsFollow> {

    void updateFollowState(@Param("formUser") String formUser, @Param("toUser") String toUser);
}




