package com.zhangzc.sharethingsearchapi.rpc;

import com.zhangzc.sharethingsearchapi.pojo.req.EsArticleDto;

import java.util.List;

public interface EsRpc {
    Long addArticles(List<EsArticleDto> esArticleDto);

    List<EsArticleDto> search(String keyword);
    
    // Add Milvus search capability
    List<EsArticleDto> vectorSearch(String keyword, String index);

    /**
     * 混合检索 (ES 关键词 + Milvus 向量)
     * @param keyword 搜索关键词
     * @return 混合排序后的结果
     */
    List<EsArticleDto> hybridSearch(String keyword);
}
