package com.zhangzc.sharethingsearchbiz.service.rpc;

import com.zhangzc.milvusspringbootstart.utills.EmbeddingUtil;

import com.zhangzc.milvusspringbootstart.rerank.service.RerankModelService;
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
import java.util.stream.Collectors;

import com.zhangzc.sharethingsearchbiz.utils.HybridSearchUtil;

import java.util.concurrent.CompletableFuture;
import java.util.concurrent.ThreadPoolExecutor;
import org.springframework.scheduling.concurrent.ThreadPoolTaskExecutor;

import dev.langchain4j.data.segment.TextSegment;
import dev.langchain4j.model.scoring.ScoringModel;
import java.util.Comparator;
import java.util.Objects;
import org.springframework.beans.factory.annotation.Autowired;

@DubboService
@RequiredArgsConstructor
@Slf4j
public class EsRpcImpl implements EsRpc {
    private final EsArticleMapper esArticleMapper;
    private final MilvusArticleMapper milvusArticleMapper;
    private final EmbeddingUtil embeddingUtil;
    private final ThreadPoolTaskExecutor threadPoolTaskExecutor;
    private final RerankModelService rerankModelService;
    
    // 可选注入，如果未开启 Rerank 则为 null
    @Autowired(required = false)
    private ScoringModel scoringModel;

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
            // 映射分数
            if (esArticle.getScore() != null) {
                esArticleDto.setScore(Double.valueOf(esArticle.getScore()));
            }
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

            List<MilvusResult<MilvusArticle>> searchResult = query.getData();
            // 4. Convert to DTO
            return searchResult.stream().map(result -> {
                MilvusArticle article = result.getEntity();
                EsArticleDto dto = new EsArticleDto();
                BeanUtils.copyProperties(article, dto);
                // Map content back to contentHtmlPlain
                dto.setContentHtmlPlain(article.getContent());
                // 设置向量搜索分数 (Cosine Similiarity: 越大越相关)
                if (result.getDistance() != null) {
                    dto.setScore(result.getDistance().doubleValue());
                }
                return dto;
            }).toList();
        } catch (Exception e) {
            log.error("Error in vectorSearch", e);
        }
        return Collections.emptyList();
    }

    @Override
    public List<EsArticleDto> hybridSearch(String keyword) {
        return hybridSearch(keyword, null);
    }

    @Override
    public List<EsArticleDto> hybridSearch(String keyword, Long modelId) {
        // 1. ES 关键词检索 (Top 20)
        CompletableFuture<List<EsArticleDto>> esFuture = CompletableFuture.supplyAsync(() -> {
            try {
                List<EsArticleDto> esResults = this.search(keyword);
                if (esResults.size() > 20) {
                    return esResults.subList(0, 20);
                }
                return esResults;
            } catch (Exception e) {
                log.error("Hybrid Search - ES failed", e);
                return Collections.emptyList();
            }
        }, threadPoolTaskExecutor);

        // 2. Milvus 向量检索 (并行查 summary 和 title)
        CompletableFuture<List<EsArticleDto>> summaryVectorFuture = CompletableFuture.supplyAsync(() -> {
            try {
                List<EsArticleDto> results = this.vectorSearch(keyword, "summary_vct");
                return results != null ? results : Collections.emptyList();
            } catch (Exception e) {
                log.error("Hybrid Search - Vector (summary) failed", e);
                return Collections.emptyList();
            }
        }, threadPoolTaskExecutor);

        CompletableFuture<List<EsArticleDto>> titleVectorFuture = CompletableFuture.supplyAsync(() -> {
            try {
                List<EsArticleDto> results = this.vectorSearch(keyword, "title_vct");
                return results != null ? results : Collections.emptyList();
            } catch (Exception e) {
                log.error("Hybrid Search - Vector (title) failed", e);
                return Collections.emptyList();
            }
        }, threadPoolTaskExecutor);

        // 3. 等待所有任务完成并合并结果
        try {
            CompletableFuture.allOf(esFuture, summaryVectorFuture, titleVectorFuture).join();
            
            List<EsArticleDto> esResults = esFuture.get();
            List<EsArticleDto> vectorResults = new ArrayList<>();
            vectorResults.addAll(summaryVectorFuture.get());
            vectorResults.addAll(titleVectorFuture.get());

            // 4. RRF 融合排序 (获取候选集 Top 30)
            List<EsArticleDto> candidates = HybridSearchUtil.rrfMerge(esResults, vectorResults, 30);
            
            // 5. 重排序 (Rerank)
            if (!candidates.isEmpty()) {
                try {
                    ScoringModel currentScoringModel = null;
                    if (modelId != null) {
                        // 如果指定了模型ID，使用 RerankModelService 获取动态模型
                        currentScoringModel = rerankModelService.getScoringModel(modelId);
                    } else {
                        // 如果未指定，使用默认注入的模型（如果有）
                        currentScoringModel = scoringModel;
                    }

                    if (currentScoringModel != null) {
                        // 构建 TextSegment 列表
                        List<TextSegment> segments = candidates.stream()
                                .map(dto -> {
                                    String text = dto.getContentHtmlPlain();
                                    if (text == null) text = "";
                                    // 拼接 title 和 summary 增强上下文
                                    if (dto.getTitle() != null) text = dto.getTitle() + "\n" + text;
                                    if (dto.getSummary() != null) text = dto.getSummary() + "\n" + text;
                                    // 截断文本防止超过模型限制 (假设 1000 字符)
                                    if (text.length() > 1000) text = text.substring(0, 1000);
                                    return TextSegment.from(text);
                                })
                                .toList();

                        // 调用模型打分
                        List<Double> scores = currentScoringModel.scoreAll(segments, keyword).content();
                        
                        // 将分数设置回 DTO
                        for (int i = 0; i < candidates.size(); i++) {
                            candidates.get(i).setScore(scores.get(i));
                        }
                        
                        // 根据新分数重新排序
                        candidates.sort(Comparator.comparing(EsArticleDto::getScore).reversed());
                        
                        log.info("Rerank completed for {} candidates using modelId: {}", candidates.size(), modelId);
                    }
                } catch (Exception e) {
                    log.error("Rerank failed, fallback to RRF result", e);
                }
            }

            // 返回最终 Top 10
            if (candidates.size() > 10) {
                return candidates.subList(0, 10);
            }
            return candidates;
            
        } catch (Exception e) {
            log.error("Hybrid Search - Future join failed", e);
            return Collections.emptyList();
        }
    }
}
