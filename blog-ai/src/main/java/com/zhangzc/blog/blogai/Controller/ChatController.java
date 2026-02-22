package com.zhangzc.blog.blogai.Controller;

import com.zhangzc.blog.blogai.AiService.ChatStram4PostGrilService;
import com.zhangzc.blog.blogai.AiService.DynamicChatService;
import com.zhangzc.blog.blogai.Context.AiContext4User;
import com.zhangzc.blog.blogai.Exception.IsEmptyForChatCount;
import com.zhangzc.blog.blogai.Exception.IsEmptyForQN;
import com.zhangzc.blog.blogai.Exception.IsNoRole;
import com.zhangzc.blog.blogai.Pojo.Vo.AiMessage;
import com.zhangzc.blog.blogai.Pojo.Vo.PostGrillMessage;
import com.zhangzc.blog.blogai.Pojo.domain.TAi;
import com.zhangzc.blog.blogai.Service.TAiService;
import com.zhangzc.blog.blogai.Store.HybridChatMemoryStore;
import com.zhangzc.blog.blogai.Threds.ForDecTaiThred;

import com.zhangzc.blog.blogai.Service.VisionService;
import lombok.RequiredArgsConstructor;

import org.springframework.http.MediaType;
import org.springframework.web.bind.annotation.*;
import reactor.core.publisher.Flux;


@RequestMapping
@RestController
@RequiredArgsConstructor
public class ChatController {
    private final DynamicChatService dynamicChatService;
    private final ChatStram4PostGrilService chatStram4PostGrilService;
    private final TAiService tAiService;
    private final HybridChatMemoryStore hybridChatMemoryStore;
    private final VisionService visionService;

    @PostMapping(value = "/chat/rem", produces = MediaType.TEXT_EVENT_STREAM_VALUE)
    public Flux<String> chatWithRem(@RequestBody PostGrillMessage posterGrilMessage) throws Exception {
        //获取用户的id
        System.out.println(posterGrilMessage);
        String info = posterGrilMessage.getUserid();
        if (info.isEmpty()) {
            return Flux.empty();
        }        return chatStram4PostGrilService.chat("PostGrill_Rem_With_" + posterGrilMessage.getUserid(), posterGrilMessage.getInfo());
    }


    @PostMapping(value = "/chat/", produces = MediaType.TEXT_EVENT_STREAM_VALUE)
    public Flux<String> chat(@RequestBody AiMessage aiMessage) throws Exception {
        String qq_num = aiMessage.getQq();
        String message = aiMessage.getMessage();
        String imageUrl = aiMessage.getImageUrl();

        if (qq_num.isEmpty()) {
            throw new IsEmptyForQN("请去评论区登录一下哦", "500");
        }

        // 处理图片逻辑 (Vision Pipeline)
        if (imageUrl != null && !imageUrl.trim().isEmpty()) {
            // 使用传入的 visionModelId，如果为空则 VisionService 会使用默认策略
            String imageDescription = visionService.describeImage(aiMessage.getVisionModelId(), imageUrl);
            // 将图片描述附加到用户消息中，形成新的 Prompt
            message = String.format("[系统提示：用户上传了一张图片，内容描述如下：%s]。用户的具体问题是：%s", imageDescription, message);
        }

        TAi one = tAiService.lambdaQuery()
                .eq(TAi::getQq, qq_num)
                .eq(TAi::getIsBanned, 0)
                .eq(TAi::getRole, 1)
                .one();

        if (one == null) {
            throw new IsNoRole("你没有权限", "500");
        }

        if (one.getChatCount() == 0) {
            throw new IsEmptyForChatCount("对不起你的对话次数已经用尽了", "500");
        }
        //存入全局上下文之中
        AiContext4User.setUserId(Long.valueOf(qq_num));
        //先启动另外一个线程减去对话次数
        ForDecTaiThred forDecTaiThred = new ForDecTaiThred(tAiService, one.getId().toString());
        String call = forDecTaiThred.call();
        //返回用户的询问
        return dynamicChatService.getService(aiMessage.getModelId()).chat(qq_num + "_" + one.getId(), message);
    }

    @DeleteMapping("/chat/delete")
    public void chatDelete(@RequestBody AiMessage aiMessage) throws Exception {
        String message = aiMessage.getMessage();
        String qq = aiMessage.getQq();
        if (message.contains("请求删除聊天记录")) {
            TAi one = tAiService.lambdaQuery().eq(TAi::getQq, qq).one();
            if (one != null) {
                Integer id = one.getId();
                if (id != null) {
                    hybridChatMemoryStore.deleteMessages(qq + "_" + id.toString());
                }
            }
        }
    }
}
