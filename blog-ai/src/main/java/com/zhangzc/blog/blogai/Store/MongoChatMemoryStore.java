package com.zhangzc.blog.blogai.Store;

import com.zhangzc.blog.blogai.Pojo.domain.MongoChatMessage;
import com.zhangzc.blog.blogai.Pojo.domain.MongoChatSession;
import dev.langchain4j.data.message.AiMessage;
import dev.langchain4j.data.message.ChatMessage;
import dev.langchain4j.data.message.SystemMessage;
import dev.langchain4j.data.message.UserMessage;
import dev.langchain4j.store.memory.chat.ChatMemoryStore;
import lombok.RequiredArgsConstructor;
import lombok.extern.slf4j.Slf4j;
import org.springframework.data.domain.Sort;
import org.springframework.data.mongodb.core.MongoTemplate;
import org.springframework.data.mongodb.core.query.Criteria;
import org.springframework.data.mongodb.core.query.Query;
import org.springframework.data.mongodb.core.query.Update;
import org.springframework.stereotype.Component;

import java.time.LocalDateTime;
import java.util.ArrayList;
import java.util.List;
import java.util.stream.Collectors;

@Component
@Slf4j
@RequiredArgsConstructor
public class MongoChatMemoryStore implements ChatMemoryStore {

    private final MongoTemplate mongoTemplate;

    @Override
    public List<ChatMessage> getMessages(Object memoryId) {
        String sessionId = String.valueOf(memoryId);
        Query query = new Query(Criteria.where("session_id").is(sessionId));
        query.with(Sort.by(Sort.Direction.ASC, "created_at"));
        
        // 实际场景可能需要限制条数，例如最近50条
        // query.limit(50); 

        List<MongoChatMessage> mongoMessages = mongoTemplate.find(query, MongoChatMessage.class);
        return mongoMessages.stream()
                .map(this::toChatMessage)
                .collect(Collectors.toList());
    }

    @Override
    public void updateMessages(Object memoryId, List<ChatMessage> messages) {
        // LangChain4j 的 updateMessages 可能会全量更新（删除旧的插入新的），或者增量更新。
        // ChatMemory 的默认实现 (MessageWindowChatMemory) 会保留所有历史，所以这里的 messages 是当前窗口内的所有消息。
        // 但是，我们希望数据库存储完整的历史记录，而不是仅存储窗口内的。
        // 
        // 关键点：ChatMemoryStore 的 updateMessages 接口语义是 "保存当前状态"。
        // 如果我们直接覆盖，会导致旧历史丢失。
        // 
        // 策略：
        // 1. 我们的目标是追加新消息，而不是覆盖。
        // 2. LangChain4j 通常在对话结束后调用此方法，传入包含新 UserMessage 和新 AiMessage 的列表。
        // 3. 我们需要找出哪些是新消息并插入。
        
        String sessionId = String.valueOf(memoryId);
        
        // 简单的去重策略：检查最后一条消息是否已存在
        // 或者，更健壮的方式：仅处理 messages 列表中尚未入库的消息。
        // 由于 ChatMessage 没有 ID，我们需要自行判断。
        
        // 简化实现：我们假设 LangChain4j 每次调用 updateMessages 时，列表末尾的那些是新的。
        // 为了安全起见，我们只从 messages 中提取最后一条（如果是 AI 回复）或者最后两条（User + AI）。
        
        // 更好的做法：不要依赖 updateMessages 来做全量同步。
        // 实际上，ChatMemoryStore 接口主要用于持久化 ChatMemory 的状态。
        // 如果我们想把每次对话都存下来，我们应该去比较差异。
        
        // 方案 B：直接查找数据库中该 session 的最新消息时间，然后将 messages 中时间晚于该时间（或内容不重复）的消息插入。
        // 但 ChatMessage 没有时间戳字段。
        
        // 方案 C (推荐): 
        // 我们只在 updateMessages 中寻找那些 "未持久化" 的消息。
        // 但由于 ChatMessage 是值对象，无法标记状态。
        // 
        // 妥协方案：
        // 每次 updateMessages 被调用，通常意味着有新消息。
        // 我们遍历 messages，尝试插入。
        // 为了避免重复，我们可以先 count 数据库里的条数 N，然后跳过 messages 的前 N 条？
        // 不行，因为 ChatMemory 可能会驱逐旧消息（TokenWindow），导致 messages 列表比数据库短。
        
        // 正确的持久化逻辑应该是：
        // 当 UserMessage 产生时，Controller 层或者 Service 层显式保存。
        // 当 AiMessage 产生时，Service 层显式保存。
        // ChatMemoryStore 更多是用于 "加载" 历史。
        // 
        // 但既然实现了 ChatMemoryStore，LangChain4j 会自动调用它。
        // 我们可以利用这一机制，但要注意去重。
        // 
        // 让我们采用一种简单的策略：
        // 仅当 messages 列表中的最后一条消息与数据库中最后一条消息不同时，才插入。
        
        if (messages == null || messages.isEmpty()) {
            return;
        }

        // 获取最后一条消息
        ChatMessage lastMessage = messages.get(messages.size() - 1);
        
        // 检查数据库中该 session 的最后一条消息
        Query lastQuery = new Query(Criteria.where("session_id").is(sessionId));
        lastQuery.with(Sort.by(Sort.Direction.DESC, "created_at"));
        lastQuery.limit(1);
        MongoChatMessage dbLastMsg = mongoTemplate.findOne(lastQuery, MongoChatMessage.class);
        
        if (dbLastMsg != null && dbLastMsg.getContent() != null && dbLastMsg.getContent().equals(getText(lastMessage))) {
            // 内容相同，认为是重复调用（或者已经保存过），跳过
            // 注意：严格来说应该比较 role 和 content
            return;
        }

        // 这是一个新消息，保存它
        // 注意：ChatMemory 可能会一次性给多条（例如 System + User），或者 User + AI
        // 实际上 updateMessages 传入的是当前 Memory 中的所有消息。
        // 我们需要找出哪些是新的。
        
        // 让我们换个思路：
        // 我们不在这里做复杂的增量计算。
        // 我们假设 Controller/Service 层负责显式保存 UserMessage。
        // 这里只负责保存 AiMessage？
        // 不，这样不符合接口定义。
        
        // 最终决定：
        // 遍历传入的 messages，对于每一条，检查是否已存在于数据库。
        // 为了性能，只检查最后几条。
        
        int checkCount = 2; // 只检查最后 2 条
        int start = Math.max(0, messages.size() - checkCount);
        
        for (int i = start; i < messages.size(); i++) {
            ChatMessage msg = messages.get(i);
            if (!exists(sessionId, msg)) {
                saveMessage(sessionId, msg);
            }
        }
        
        // 更新会话的最后活跃时间
        updateSessionTime(sessionId);
    }

    @Override
    public void deleteMessages(Object memoryId) {
        String sessionId = String.valueOf(memoryId);
        Query query = new Query(Criteria.where("session_id").is(sessionId));
        mongoTemplate.remove(query, MongoChatMessage.class);
    }

    private boolean exists(String sessionId, ChatMessage msg) {
        // 简单查重：根据 session_id, role, content 查最近的一条
        Query query = new Query(Criteria.where("session_id").is(sessionId)
                .and("content").is(getText(msg))
                .and("role").is(msg.type()));
        // 限制在最近 1 分钟内？或者只查最后一条？
        // 为了防止误判（用户发了两次一样的），可以结合时间，但这里没有时间。
        // 暂时只查是否存在。
        return mongoTemplate.exists(query, MongoChatMessage.class);
    }

    private void saveMessage(String sessionId, ChatMessage msg) {
        MongoChatMessage doc = new MongoChatMessage();
        doc.setSessionId(sessionId);
        doc.setType(msg.type());
        doc.setContent(getText(msg));
        doc.setCreatedAt(LocalDateTime.now());
        // doc.setTokenCount(...) // 需要 Tokenizer 才能计算
        mongoTemplate.save(doc);
    }
    
    private void updateSessionTime(String sessionId) {
        Query query = new Query(Criteria.where("id").is(sessionId));
        Update update = new Update().set("updated_at", LocalDateTime.now());
        mongoTemplate.updateFirst(query, update, MongoChatSession.class);
    }

    private ChatMessage toChatMessage(MongoChatMessage doc) {
        switch (doc.getType()) {
            case USER:
                return UserMessage.from(doc.getContent());
            case AI:
                return AiMessage.from(doc.getContent());
            case SYSTEM:
                return SystemMessage.from(doc.getContent());
            default:
                // 暂不支持 ToolExecution 等复杂消息的持久化回显，先作为 SystemMessage 处理并标记
                return SystemMessage.from("Unsupported message type: " + doc.getType() + " content: " + doc.getContent());
        }
    }

    private String getText(ChatMessage msg) {
        if (msg instanceof UserMessage) {
            return ((UserMessage) msg).singleText();
        } else if (msg instanceof AiMessage) {
            return ((AiMessage) msg).text();
        } else if (msg instanceof SystemMessage) {
            return ((SystemMessage) msg).text();
        }
        return msg.toString();
    }
}
