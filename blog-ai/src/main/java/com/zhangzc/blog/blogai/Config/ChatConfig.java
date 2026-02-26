package com.zhangzc.blog.blogai.Config;


import com.zhangzc.blog.blogai.Pojo.domain.TLlmModel;
import com.zhangzc.blog.blogai.Service.TLlmModelService;
import com.zhangzc.blog.blogai.Store.HybridChatMemoryStore;
import dev.langchain4j.memory.ChatMemory;
import dev.langchain4j.memory.chat.ChatMemoryProvider;
import dev.langchain4j.memory.chat.MessageWindowChatMemory;
import dev.langchain4j.model.openai.OpenAiChatModel;
import dev.langchain4j.model.openai.OpenAiStreamingChatModel;
import lombok.RequiredArgsConstructor;
import org.springframework.context.annotation.Bean;
import org.springframework.context.annotation.Configuration;

@Configuration
@RequiredArgsConstructor
public class ChatConfig {

    private final HybridChatMemoryStore hybridChatMemoryStore;
    private final TLlmModelService tLlmModelService;

    @Bean
    public ChatMemory chatMemory() {
        return MessageWindowChatMemory.builder()
                .maxMessages(30)
                .build();
    }

    @Bean
    public ChatMemoryProvider chatMemoryProvider() {
        ChatMemoryProvider chatMemoryProvider = memoryid -> MessageWindowChatMemory.builder()
                .maxMessages(30)
                .id(memoryid)
                .chatMemoryStore(hybridChatMemoryStore)
                .build();
        return chatMemoryProvider;
    }

    @Bean
    public OpenAiChatModel openAiChatModel() {
        TLlmModel modelConfig = loadDefaultModel();
        OpenAiChatModel.OpenAiChatModelBuilder builder = OpenAiChatModel.builder()
                .apiKey(modelConfig.getApiKey())
                .modelName(modelConfig.getModelCode())
                .logRequests(false)
                .logResponses(false);
        if (modelConfig.getBaseUrl() != null && !modelConfig.getBaseUrl().isBlank()) {
            builder.baseUrl(modelConfig.getBaseUrl());
        }
        return builder.build();
    }

    @Bean
    public OpenAiStreamingChatModel openAiStreamingChatModel() {
        TLlmModel modelConfig = loadDefaultModel();
        OpenAiStreamingChatModel.OpenAiStreamingChatModelBuilder builder = OpenAiStreamingChatModel.builder()
                .apiKey(modelConfig.getApiKey())
                .modelName(modelConfig.getModelCode())
                .logRequests(false)
                .logResponses(false);
        if (modelConfig.getBaseUrl() != null && !modelConfig.getBaseUrl().isBlank()) {
            builder.baseUrl(modelConfig.getBaseUrl());
        }
        return builder.build();
    }

    private TLlmModel loadDefaultModel() {
        TLlmModel modelConfig = tLlmModelService.lambdaQuery()
                .eq(TLlmModel::getIsEnable, 1)
                .last("LIMIT 1")
                .one();
        if (modelConfig == null) {
            throw new IllegalStateException("No enabled LLM model configuration found.");
        }
        if (modelConfig.getApiKey() == null || modelConfig.getApiKey().isBlank()) {
            throw new IllegalStateException("LLM model apiKey is missing.");
        }
        return modelConfig;
    }
}
