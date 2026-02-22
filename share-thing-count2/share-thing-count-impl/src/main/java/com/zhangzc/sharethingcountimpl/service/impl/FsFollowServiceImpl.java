package com.zhangzc.sharethingcountimpl.service.impl;

import com.baomidou.mybatisplus.extension.service.impl.ServiceImpl;
import com.zhangzc.sharethingcountimpl.pojo.domain.FsFollow;
import com.zhangzc.sharethingcountimpl.service.FsFollowService;
import com.zhangzc.sharethingcountimpl.mapper.FsFollowMapper;
import org.springframework.stereotype.Service;

/**
 * @author 吃饭
 * @description 针对表【fs_follow(关注)】的数据库操作Service实现
 * @createDate 2025-11-27 21:51:36
 */
@Service
public class FsFollowServiceImpl extends ServiceImpl<FsFollowMapper, FsFollow>
        implements FsFollowService {

    public Boolean updateFollowState(String formUser, String toUser) {
        try {
            this.baseMapper.updateFollowState(formUser, toUser);
            return true;
        } catch (Exception e) {
            throw new RuntimeException(e);
        }
    }
}




