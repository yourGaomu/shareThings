package com.zhangzc.sharethingsearchapi.pojo.req;

import lombok.Data;

import java.io.Serializable;
import java.util.List;

@Data
public class EsArticleDto implements Serializable {

    private String id;

    private String title;

    private String summary;

    private String contentHtmlPlain;

    private List<Integer> labelIds;

    private String labelNames;

    private Integer state;

    private Boolean isDeleted;

    private Long authorId;

    private String authorName;

    private String authorLevel;

    private Long pv;

    private Long likeCount;

    private Long commentCount;

    private Integer top;

    /**
     * 搜索相关性分数
     */
    private Double score;


}
