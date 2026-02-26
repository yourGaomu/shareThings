package com.zhangzc.blog.blogai.Pojo.Vo;

import lombok.AllArgsConstructor;
import lombok.Data;
import lombok.NoArgsConstructor;

import javax.annotation.Nullable;

@Data
@AllArgsConstructor
@NoArgsConstructor
public class AiMessage {
    private String message;
    private String qq;
    private Long modelId;
    @Nullable
    private String sessionId;
    @Nullable
    private Long visionModelId;
    @Nullable
    private String imageUrl;
}
