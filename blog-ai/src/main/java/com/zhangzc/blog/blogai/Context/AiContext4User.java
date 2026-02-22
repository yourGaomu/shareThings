package com.zhangzc.blog.blogai.Context;

import org.springframework.stereotype.Component;

public class AiContext4User {
    private static ThreadLocal<Long> userId = new ThreadLocal<>();

    public static void setUserId(Long id) {
        userId.set(id);
    }

    public static Long getUserId() {
        return userId.get();
    }

    public static void removeUserId() {
        userId.remove();
    }

}
