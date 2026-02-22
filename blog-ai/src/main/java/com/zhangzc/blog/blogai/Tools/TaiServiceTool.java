//package com.zhangzc.blog.blogai.Tools;
//
//import com.zhangzc.blog.blogai.Pojo.domain.MilvusArticle;
//import com.zhangzc.blog.blogai.Service.TAiService;
//import com.zhangzc.blog.blogai.Utils.RedisUtil;
//import dev.langchain4j.agent.tool.P;
//import dev.langchain4j.agent.tool.Tool;
//import lombok.RequiredArgsConstructor;
//import org.springframework.stereotype.Component;
//
//import java.util.List;
//
//@Component
//@RequiredArgsConstructor
//public class TaiServiceTool {
//    private final TAiService tAiService;
//    private final RedisUtil redisUtil;
//
//
//
//    @Tool("根据用户想要查找的相关学术文献进行查找,其中这个函数的返回值，将会忽略掉向量数据，只会得到具体的对象数据")
//    public List<MilvusArticle> findArt(@P("用户输入的相关的关键词") String keyWord,
//            @P("用户想要查找的文献的索引,比如“title_vct，content_vct,summary_vct，这三个其中一个") String index) {
//        List<MilvusArticle> search = milvusUtil.search(null, keyWord, index);
//        search.forEach(result->{
//            result.setId(null);
//        });
//        return search;
//    }
//}
//
