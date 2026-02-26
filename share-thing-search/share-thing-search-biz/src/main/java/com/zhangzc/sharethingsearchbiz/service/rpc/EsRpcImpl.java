package com.zhangzc.sharethingsearchbiz.service.rpc;

import com.zhangzc.milvusspringbootstart.utills.EmbeddingUtil;
import com.zhangzc.sharethingsearchapi.pojo.req.EsArticleDto;
import com.zhangzc.sharethingsearchapi.rpc.EsRpc;
import com.zhangzc.sharethingsearchbiz.esMapper.EsArticleMapper;
import com.zhangzc.sharethingsearchbiz.esPojo.EsArticle;
import com.zhangzc.sharethingsearchbiz.milvusMapper.MilvusArticleMapper;
import com.zhangzc.sharethingsearchbiz.milvusPojo.MilvusArticle;
import io.milvus.v2.service.vector.response.InsertResp;
import lombok.RequiredArgsConstructor;
import lombok.extern.slf4j.Slf4j;
import org.apache.dubbo.config.annotation.DubboService;
import org.dromara.easyes.core.conditions.select.LambdaEsQueryWrapper;

import org.dromara.milvus.plus.core.conditions.LambdaQueryWrapper;
import org.dromara.milvus.plus.model.vo.MilvusResp;
import org.dromara.milvus.plus.model.vo.MilvusResult;
import org.springframework.beans.BeanUtils;

import java.util.ArrayList;
import java.util.Collections;
import java.util.List;
import java.util.Map;

@DubboService
@RequiredArgsConstructor
@Slf4j
public class EsRpcImpl implements EsRpc {
    private final EsArticleMapper esArticleMapper;
    private final MilvusArticleMapper milvusArticleMapper;
    private final EmbeddingUtil embeddingUtil;

    @Override
    public Long addArticles(List<EsArticleDto> esArticleDto) {
        try {
            // 1. Save to ES
            List<EsArticle> list = esArticleDto.stream().map(esArticleDto1 -> {
                EsArticle esArticle = new EsArticle();
                BeanUtils.copyProperties(esArticleDto1, esArticle);
                return esArticle;
            }).toList();
            Integer i = esArticleMapper.insertBatch(list);

            // 2. Save to Milvus
            List<MilvusArticle> milvusArticles = new ArrayList<>();
            for (EsArticleDto dto : esArticleDto) {
                try {
                    MilvusArticle baseMilvusArticle = new MilvusArticle();
                    BeanUtils.copyProperties(dto, baseMilvusArticle);
                    // Map contentHtmlPlain to content (temporary holder)
                    baseMilvusArticle.setContent(dto.getContentHtmlPlain());
                    baseMilvusArticle.setArticleId(dto.getId()); // Store original article ID

                    // Generate vectors for title and summary
                    if (dto.getTitle() != null) {
                        baseMilvusArticle.setTitle_vct(embeddingUtil.embed(dto.getTitle()));
                    }
                    if (dto.getSummary() != null) {
                        baseMilvusArticle.setSummary_vct(embeddingUtil.embed(dto.getSummary()));
                    }
                    
                    if (dto.getContentHtmlPlain() != null) {
                        String content = dto.getContentHtmlPlain();
                        // Use chunking embedding
                        // embeddingUtil.embed(content, 500) returns Map<String, List<Float>>
                        // Key is the text segment, Value is the vector
                        Map<String, List<Float>> contentEmbeddings = embeddingUtil.embed(content, 500);
                        
                        int chunkIndex = 0;
                        for (Map.Entry<String, List<Float>> entry : contentEmbeddings.entrySet()) {
                            String segmentText = entry.getKey();
                            List<Float> vector = entry.getValue();
                            
                            MilvusArticle chunkArticle = new MilvusArticle();
                            BeanUtils.copyProperties(baseMilvusArticle, chunkArticle); 
                            
                            // Set unique ID for this chunk
                            chunkArticle.setId(dto.getId() + "_" + chunkIndex);
                            chunkArticle.setContent_vct(vector);
                            // Store the specific text segment for this chunk!
                            chunkArticle.setContent(segmentText);
                            
                            milvusArticles.add(chunkArticle);
                            chunkIndex++;
                        }
                        
                        // If no content vectors (empty content), still add the base article if title/summary exists?
                        if (contentEmbeddings.isEmpty() && (baseMilvusArticle.getTitle_vct() != null || baseMilvusArticle.getSummary_vct() != null)) {
                             baseMilvusArticle.setId(dto.getId() + "_0");
                             milvusArticles.add(baseMilvusArticle);
                        }
                    } else {
                         baseMilvusArticle.setId(dto.getId() + "_0");
                         milvusArticles.add(baseMilvusArticle);
                    }
                } catch (Exception e) {
                    log.error("Failed to process Milvus article for id: {}", dto.getId(), e);
                }
            }
            
            if (!milvusArticles.isEmpty()) {
                MilvusResp<InsertResp> insert = milvusArticleMapper.insert(milvusArticles);
            }

            return Long.valueOf(i.toString());
        } catch (Exception e) {
            log.error("Error adding articles", e);
            throw new RuntimeException(e);
        }
    }

    @Override
    public List<EsArticleDto> search(String keyword) {
        LambdaEsQueryWrapper<EsArticle> queryWrapper = new LambdaEsQueryWrapper<>();
        queryWrapper
                .like(EsArticle::getTitle, keyword)
                .or()
                .like(EsArticle::getSummary, keyword)
                .eq(EsArticle::getIsDeleted, false)
                .eq(EsArticle::getState, 1)
                .sortByScore(true)
        ;
        List<EsArticle> list = esArticleMapper.selectList(queryWrapper);
        return list.stream().map(esArticle -> {
            EsArticleDto esArticleDto = new EsArticleDto();
            BeanUtils.copyProperties(esArticle, esArticleDto);
            return esArticleDto;
        }).toList();
    }

    @Override
    public List<EsArticleDto> vectorSearch(String keyword, String index) {
        try {
            // 1. Generate vector for keyword
            List<Float> vector = embeddingUtil.embed(keyword);

            // 2. Build query
            LambdaQueryWrapper<MilvusArticle> wrapper = milvusArticleMapper.queryWrapper();
            if ("title_vct".equalsIgnoreCase(index)) {
                wrapper.vector(MilvusArticle::getTitle_vct, vector);
            } else if ("content_vct".equalsIgnoreCase(index)) {
                wrapper.vector(MilvusArticle::getContent_vct, vector);
            } else if ("summary_vct".equalsIgnoreCase(index)) {
                wrapper.vector(MilvusArticle::getSummary_vct, vector);
            } else {
                wrapper.vector(MilvusArticle::getSummary_vct, vector);
            }

            wrapper.topK(3);

            // 3. Search
            MilvusResp<List<MilvusResult<MilvusArticle>>> query = wrapper.query();
            if (!query.isSuccess()||query.getData().isEmpty()){
                //没有数据
                return List.of();
            }

            List<MilvusArticle> searchResult =query.getData().stream().map(MilvusResult::getEntity).toList();
            // 4. Convert to DTO
            return searchResult.stream().map(article -> {
                EsArticleDto dto = new EsArticleDto();
                BeanUtils.copyProperties(article, dto);
                // Map content back to contentHtmlPlain
                dto.setContentHtmlPlain(article.getContent());
                return dto;
            }).toList();
        } catch (Exception e) {
            log.error("Error in vectorSearch", e);
        }
        return Collections.emptyList();
    }
}
