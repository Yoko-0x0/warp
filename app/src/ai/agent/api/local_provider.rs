use std::sync::Arc;

use anyhow::anyhow;
use futures_util::StreamExt as _;
use serde_json::{Value, json};
use uuid::Uuid;
use warp_multi_agent_api as api;

use super::{ConvertToAPITypeError, RequestParams, ResponseStream};
use crate::ai::agent::{
    AIAgentActionResult, AIAgentActionResultType, AIAgentContext, AIAgentInput,
};
use crate::server::server_api::{AIApiError, ServerApi};

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
enum ProviderProtocol {
    OpenaiChatCompletions,
    OpenaiResponses,
    AnthropicMessages,
}

#[derive(Debug, Clone)]
struct ResolvedProvider {
    endpoint_url: String,
    api_key: String,
    model_name: String,
    protocol: ProviderProtocol,
}

#[derive(Debug, Clone, Default)]
struct PendingToolCall {
    id: String,
    name: String,
    arguments: String,
}

pub fn should_use_local_provider(params: &RequestParams, server_api: &ServerApi) -> bool {
    let model_id = params.model.as_str();
    if let Some(custom_providers) = &params.custom_model_providers
        && custom_providers.providers.iter().any(|provider| {
            provider
                .models
                .iter()
                .any(|m| m.config_key == model_id || m.slug == model_id)
        })
    {
        return true;
    }

    if server_api.access_token_ignoring_validity().is_none() {
        return true;
    }

    false
}

pub async fn generate_local_multi_agent_output(
    params: RequestParams,
    cancellation_rx: futures::channel::oneshot::Receiver<()>,
) -> Result<ResponseStream, ConvertToAPITypeError> {
    let conversation_id = params
        .conversation_token
        .as_ref()
        .map(|token| token.as_str().to_owned())
        .filter(|id| !id.is_empty())
        .unwrap_or_else(|| Uuid::new_v4().to_string());
    let request_id = Uuid::new_v4().to_string();

    if is_passive_or_auxiliary_input(&params.input) {
        let stream = async_stream::stream! {
            yield Ok(make_init_event(&request_id, &conversation_id));
            yield Ok(make_finished_event(None));
        };
        return Ok(Box::pin(stream.take_until(cancellation_rx)));
    }

    let resolved = match resolve_provider(&params) {
        Ok(provider) => provider,
        Err(message) => {
            let stream = async_stream::stream! {
                yield Err(Arc::new(AIApiError::Other(anyhow!("{message}"))));
            };
            return Ok(Box::pin(stream.take_until(cancellation_rx)));
        }
    };

    let task_id = params
        .tasks
        .first()
        .map(|t| t.id.clone())
        .or_else(|| params.target_task_id.clone())
        .unwrap_or_else(|| Uuid::new_v4().to_string());
    let needs_create_task = params.tasks.is_empty();

    let persisted_input_messages = build_persisted_input_messages(&params.input, &task_id);
    let system_prompt = build_system_prompt(&params);
    let chat_messages = build_chat_messages(&params.tasks, &params.input);
    let tools = build_tool_definitions(resolved.protocol);

    let stream = async_stream::stream! {
        yield Ok(make_init_event(&request_id, &conversation_id));

        let mut initial_actions = Vec::new();
        if needs_create_task {
            initial_actions.push(api::ClientAction {
                action: Some(api::client_action::Action::CreateTask(
                    api::client_action::CreateTask {
                        task: Some(api::Task {
                            id: task_id.clone(),
                            description: "Conversation".to_owned(),
                            ..Default::default()
                        }),
                    },
                )),
            });
        }
        let mut init_messages = persisted_input_messages;
        init_messages.push(api::Message {
            id: Uuid::new_v4().to_string(),
            task_id: task_id.clone(),
            message: Some(api::message::Message::ModelUsed(api::message::ModelUsed {
                model_id: params.model.as_str().to_owned(),
                model_display_name: resolved.model_name.clone(),
                is_fallback: false,
                prompt_cache_expires_at: None,
            })),
            ..Default::default()
        });
        initial_actions.push(api::ClientAction {
            action: Some(api::client_action::Action::AddMessagesToTask(
                api::client_action::AddMessagesToTask {
                    task_id: task_id.clone(),
                    messages: init_messages,
                },
            )),
        });
        yield Ok(make_client_actions_event(initial_actions));

        let client = reqwest::Client::builder()
            .connect_timeout(std::time::Duration::from_secs(30))
            .build()
            .unwrap_or_else(|_| reqwest::Client::new());

        let request_builder = build_http_request(&client, &resolved, &system_prompt, &chat_messages, &tools);
        let response = match request_builder.send().await {
            Ok(resp) => resp,
            Err(err) => {
                yield Err(Arc::new(AIApiError::Transport(err)));
                return;
            }
        };

        if !response.status().is_success() {
            let status = response.status();
            let body = response
                .text()
                .await
                .unwrap_or_else(|e| format!("(no response body: {e})"));
            yield Err(Arc::new(AIApiError::ErrorStatus(status, body)));
            return;
        }

        let mut byte_stream = response.bytes_stream();
        let mut sse_buffer = String::new();
        let mut text_message_id: Option<String> = None;
        let mut reasoning_message_id: Option<String> = None;
        let mut in_think_block = false;
        let mut think_tag_buffer = String::new();
        let mut pending_tool_calls: Vec<PendingToolCall> = Vec::new();
        let mut usage_tokens: Option<(u32, u32)> = None;

        while let Some(chunk_result) = byte_stream.next().await {
            let chunk = match chunk_result {
                Ok(bytes) => bytes,
                Err(err) => {
                    yield Err(Arc::new(AIApiError::Transport(err)));
                    return;
                }
            };
            sse_buffer.push_str(&String::from_utf8_lossy(&chunk));

            while let Some(newline_pos) = sse_buffer.find('\n') {
                let mut line = sse_buffer[..newline_pos].to_owned();
                sse_buffer.drain(..=newline_pos);
                if line.ends_with('\r') {
                    line.pop();
                }
                let trimmed = line.trim();
                if trimmed.is_empty() || trimmed.starts_with(':') || trimmed.starts_with("event:") {
                    continue;
                }
                let Some(data_str) = trimmed.strip_prefix("data:") else {
                    continue;
                };
                let data_str = data_str.trim();
                if data_str.is_empty() || data_str == "[DONE]" {
                    continue;
                }

                let Ok(json_val) = serde_json::from_str::<Value>(data_str) else {
                    continue;
                };

                if let Some(err_msg) = extract_error_from_sse(&json_val) {
                    yield Err(Arc::new(AIApiError::Other(anyhow!("{err_msg}"))));
                    return;
                }

                let mut delta_reasoning = String::new();
                let mut delta_text = String::new();

                match resolved.protocol {
                    ProviderProtocol::OpenaiChatCompletions => {
                        if let Some(usage) = json_val.get("usage") {
                            let prompt_tok = usage
                                .get("prompt_tokens")
                                .and_then(Value::as_u64)
                                .unwrap_or(0) as u32;
                            let comp_tok = usage
                                .get("completion_tokens")
                                .and_then(Value::as_u64)
                                .unwrap_or(0) as u32;
                            if prompt_tok > 0 || comp_tok > 0 {
                                usage_tokens = Some((prompt_tok, comp_tok));
                            }
                        }
                        if let Some(choice) = json_val
                            .get("choices")
                            .and_then(Value::as_array)
                            .and_then(|arr| arr.first())
                            && let Some(delta) = choice.get("delta")
                        {
                            if let Some(r) = delta
                                .get("reasoning_content")
                                .or_else(|| delta.get("reasoning"))
                                .and_then(Value::as_str)
                            {
                                delta_reasoning.push_str(r);
                            }
                            if let Some(c) = delta.get("content").and_then(Value::as_str) {
                                split_think_tags(
                                    c,
                                    &mut in_think_block,
                                    &mut think_tag_buffer,
                                    &mut delta_reasoning,
                                    &mut delta_text,
                                );
                            }
                            if let Some(tc_arr) = delta.get("tool_calls").and_then(Value::as_array) {
                                for tc in tc_arr {
                                    let idx = tc
                                        .get("index")
                                        .and_then(Value::as_u64)
                                        .unwrap_or(0) as usize;
                                    while pending_tool_calls.len() <= idx {
                                        pending_tool_calls.push(PendingToolCall::default());
                                    }
                                    let entry = &mut pending_tool_calls[idx];
                                    if let Some(id) = tc.get("id").and_then(Value::as_str)
                                        && !id.is_empty()
                                    {
                                        entry.id = id.to_owned();
                                    }
                                    if let Some(func) = tc.get("function") {
                                        if let Some(name) = func.get("name").and_then(Value::as_str)
                                            && !name.is_empty()
                                        {
                                            entry.name.push_str(name);
                                        }
                                        if let Some(args) =
                                            func.get("arguments").and_then(Value::as_str)
                                        {
                                            entry.arguments.push_str(args);
                                        }
                                    }
                                }
                            }
                        }
                    }
                    ProviderProtocol::AnthropicMessages => {
                        let event_type = json_val
                            .get("type")
                            .and_then(Value::as_str)
                            .unwrap_or_default();
                        match event_type {
                            "content_block_start" => {
                                if let Some(cb) = json_val.get("content_block")
                                    && cb.get("type").and_then(Value::as_str) == Some("tool_use")
                                {
                                    let id = cb
                                        .get("id")
                                        .and_then(Value::as_str)
                                        .unwrap_or_default()
                                        .to_owned();
                                    let name = cb
                                        .get("name")
                                        .and_then(Value::as_str)
                                        .unwrap_or_default()
                                        .to_owned();
                                    pending_tool_calls.push(PendingToolCall {
                                        id,
                                        name,
                                        arguments: String::new(),
                                    });
                                }
                            }
                            "content_block_delta" => {
                                if let Some(delta) = json_val.get("delta") {
                                    let dtype = delta
                                        .get("type")
                                        .and_then(Value::as_str)
                                        .unwrap_or_default();
                                    match dtype {
                                        "text_delta" => {
                                            if let Some(t) =
                                                delta.get("text").and_then(Value::as_str)
                                            {
                                                split_think_tags(
                                                    t,
                                                    &mut in_think_block,
                                                    &mut think_tag_buffer,
                                                    &mut delta_reasoning,
                                                    &mut delta_text,
                                                );
                                            }
                                        }
                                        "thinking_delta" => {
                                            if let Some(t) =
                                                delta.get("thinking").and_then(Value::as_str)
                                            {
                                                delta_reasoning.push_str(t);
                                            }
                                        }
                                        "input_json_delta" => {
                                            if let Some(partial) =
                                                delta.get("partial_json").and_then(Value::as_str)
                                                && let Some(last) = pending_tool_calls.last_mut()
                                            {
                                                last.arguments.push_str(partial);
                                            }
                                        }
                                        _ => {}
                                    }
                                }
                            }
                            _ => {}
                        }
                    }
                    ProviderProtocol::OpenaiResponses => {
                        let event_type = json_val
                            .get("type")
                            .and_then(Value::as_str)
                            .unwrap_or_default();
                        match event_type {
                            "response.output_text.delta" => {
                                if let Some(delta) = json_val.get("delta").and_then(Value::as_str) {
                                    split_think_tags(
                                        delta,
                                        &mut in_think_block,
                                        &mut think_tag_buffer,
                                        &mut delta_reasoning,
                                        &mut delta_text,
                                    );
                                }
                            }
                            "response.reasoning_summary_text.delta" => {
                                if let Some(delta) = json_val.get("delta").and_then(Value::as_str) {
                                    delta_reasoning.push_str(delta);
                                }
                            }
                            "response.output_item.added" => {
                                if let Some(item) = json_val.get("item")
                                    && item.get("type").and_then(Value::as_str)
                                        == Some("function_call")
                                {
                                    let id = item
                                        .get("call_id")
                                        .or_else(|| item.get("id"))
                                        .and_then(Value::as_str)
                                        .unwrap_or_default()
                                        .to_owned();
                                    let name = item
                                        .get("name")
                                        .and_then(Value::as_str)
                                        .unwrap_or_default()
                                        .to_owned();
                                    pending_tool_calls.push(PendingToolCall {
                                        id,
                                        name,
                                        arguments: String::new(),
                                    });
                                }
                            }
                            "response.function_call_arguments.delta" => {
                                if let Some(delta) = json_val.get("delta").and_then(Value::as_str)
                                    && let Some(last) = pending_tool_calls.last_mut()
                                {
                                    last.arguments.push_str(delta);
                                }
                            }
                            _ => {}
                        }
                    }
                }

                if !delta_reasoning.is_empty() {
                    let event = emit_reasoning_delta(
                        &task_id,
                        &mut reasoning_message_id,
                        delta_reasoning,
                    );
                    yield Ok(event);
                }

                if !delta_text.is_empty() {
                    let event = emit_text_delta(&task_id, &mut text_message_id, delta_text);
                    yield Ok(event);
                }
            }
        }

        if !think_tag_buffer.is_empty() {
            let leftover = std::mem::take(&mut think_tag_buffer);
            if in_think_block {
                yield Ok(emit_reasoning_delta(
                    &task_id,
                    &mut reasoning_message_id,
                    leftover,
                ));
            } else {
                yield Ok(emit_text_delta(&task_id, &mut text_message_id, leftover));
            }
        }

        let mut tool_messages = Vec::new();
        for pending in pending_tool_calls {
            if pending.name.is_empty() {
                continue;
            }
            let tool_call_id = if pending.id.is_empty() {
                Uuid::new_v4().to_string()
            } else {
                pending.id
            };
            if let Some(tool) = parse_tool_call(&pending.name, &pending.arguments) {
                let server_data = encode_local_tool_meta(&pending.name, &pending.arguments);
                tool_messages.push(api::Message {
                    id: Uuid::new_v4().to_string(),
                    task_id: task_id.clone(),
                    server_message_data: server_data,
                    message: Some(api::message::Message::ToolCall(api::message::ToolCall {
                        tool_call_id,
                        tool: Some(tool),
                    })),
                    ..Default::default()
                });
            }
        }

        if !tool_messages.is_empty() {
            yield Ok(make_client_actions_event(vec![api::ClientAction {
                action: Some(api::client_action::Action::AddMessagesToTask(
                    api::client_action::AddMessagesToTask {
                        task_id: task_id.clone(),
                        messages: tool_messages,
                    },
                )),
            }]));
        }

        yield Ok(make_finished_event(usage_tokens));
    };

    Ok(Box::pin(stream.take_until(cancellation_rx)))
}

fn is_passive_or_auxiliary_input(inputs: &[AIAgentInput]) -> bool {
    inputs.len() == 1
        && matches!(
            inputs.first(),
            Some(AIAgentInput::TriggerPassiveSuggestion { .. })
        )
}

fn resolve_provider(params: &RequestParams) -> Result<ResolvedProvider, String> {
    let model_id = params.model.as_str();

    if let Some(custom_providers) = &params.custom_model_providers {
        for provider in &custom_providers.providers {
            if let Some(model) = provider
                .models
                .iter()
                .find(|m| m.config_key == model_id || m.slug == model_id)
            {
                return Ok(build_resolved_custom_provider(provider, &model.slug));
            }
        }

        if let Some(provider) = custom_providers.providers.first()
            && let Some(model) = provider.models.first()
        {
            return Ok(build_resolved_custom_provider(provider, &model.slug));
        }
    }

    if let Some(keys) = &params.api_keys {
        if !keys.anthropic.trim().is_empty() {
            let model_name = if model_id.starts_with("claude") {
                model_id.to_owned()
            } else {
                "claude-sonnet-4-20250514".to_owned()
            };
            return Ok(ResolvedProvider {
                endpoint_url: "https://api.anthropic.com/v1/messages".to_owned(),
                api_key: keys.anthropic.trim().to_owned(),
                model_name,
                protocol: ProviderProtocol::AnthropicMessages,
            });
        }
        if !keys.openai.trim().is_empty() {
            let model_name = if model_id.starts_with("gpt-") || model_id.starts_with("o") {
                model_id.to_owned()
            } else {
                "gpt-4o".to_owned()
            };
            return Ok(ResolvedProvider {
                endpoint_url: "https://api.openai.com/v1/chat/completions".to_owned(),
                api_key: keys.openai.trim().to_owned(),
                model_name,
                protocol: ProviderProtocol::OpenaiChatCompletions,
            });
        }
        if !keys.open_router.trim().is_empty() {
            let model_name = if model_id.contains('/') {
                model_id.to_owned()
            } else {
                "openai/gpt-4o-mini".to_owned()
            };
            return Ok(ResolvedProvider {
                endpoint_url: "https://openrouter.ai/api/v1/chat/completions".to_owned(),
                api_key: keys.open_router.trim().to_owned(),
                model_name,
                protocol: ProviderProtocol::OpenaiChatCompletions,
            });
        }
        if !keys.google.trim().is_empty() {
            let model_name = if model_id.starts_with("gemini") {
                model_id.to_owned()
            } else {
                "gemini-2.5-flash".to_owned()
            };
            return Ok(ResolvedProvider {
                endpoint_url:
                    "https://generativelanguage.googleapis.com/v1beta/openai/chat/completions"
                        .to_owned(),
                api_key: keys.google.trim().to_owned(),
                model_name,
                protocol: ProviderProtocol::OpenaiChatCompletions,
            });
        }
    }

    Err(
        "No custom endpoint or API key configured. Please add a Custom Endpoint (e.g., MiniMax, DeepSeek, Ollama) or API Key in Settings > AI."
            .to_owned(),
    )
}

fn build_resolved_custom_provider(
    provider: &api::request::settings::custom_model_providers::CustomModelProvider,
    model_slug: &str,
) -> ResolvedProvider {
    use api::request::settings::custom_model_providers::CustomEndpointSchema as ProtoSchema;

    let raw_url = provider.base_url.trim().trim_end_matches('/');
    let proto_schema =
        ProtoSchema::try_from(provider.schema).unwrap_or(ProtoSchema::OpenaiChatCompletions);

    let (protocol, endpoint_url) = if raw_url.ends_with("/anthropic")
        || raw_url.contains("/anthropic/")
        || proto_schema == ProtoSchema::AnthropicMessages
    {
        let url = if raw_url.ends_with("/v1/messages") || raw_url.ends_with("/messages") {
            raw_url.to_owned()
        } else if raw_url.ends_with("/v1") {
            format!("{raw_url}/messages")
        } else {
            format!("{raw_url}/v1/messages")
        };
        (ProviderProtocol::AnthropicMessages, url)
    } else if proto_schema == ProtoSchema::OpenaiResponses || raw_url.ends_with("/responses") {
        let url = if raw_url.ends_with("/responses") {
            raw_url.to_owned()
        } else if raw_url.ends_with("/v1") {
            format!("{raw_url}/responses")
        } else {
            format!("{raw_url}/v1/responses")
        };
        (ProviderProtocol::OpenaiResponses, url)
    } else {
        let url = if raw_url.ends_with("/chat/completions") {
            raw_url.to_owned()
        } else if raw_url.ends_with("/v1")
            || raw_url.ends_with("/v4")
            || raw_url.ends_with("/openai")
        {
            format!("{raw_url}/chat/completions")
        } else {
            format!("{raw_url}/v1/chat/completions")
        };
        (ProviderProtocol::OpenaiChatCompletions, url)
    };

    ResolvedProvider {
        endpoint_url,
        api_key: provider.api_key.trim().to_owned(),
        model_name: model_slug.trim().to_owned(),
        protocol,
    }
}

fn build_system_prompt(params: &RequestParams) -> String {
    let cwd = params
        .session_context
        .current_working_directory()
        .as_deref()
        .unwrap_or(".");
    let shell = params
        .session_context
        .shell()
        .as_ref()
        .map(|s| format!("{s:?}"))
        .unwrap_or_else(|| "powershell".to_owned());
    let os = std::env::consts::OS;

    format!(
        "You are Warp0x0 Agent, an expert AI software engineering and terminal assistant running locally inside the user's terminal.\n\
         Environment:\n\
         - Operating System: {os}\n\
         - Shell: {shell}\n\
         - Current Working Directory: {cwd}\n\n\
         You have access to tools to run shell commands (`run_shell_command`), read files (`read_files`), edit/create files (`apply_file_diffs`), search file contents (`grep`), and find files by pattern (`file_glob`).\n\
         Prefer concise, accurate responses and use tools whenever inspecting or modifying the workspace or running commands is helpful."
    )
}

#[derive(Debug, Clone)]
enum InternalChatMessage {
    User(String),
    Assistant {
        content: String,
        tool_calls: Vec<(String, String, String)>,
    },
    ToolResult {
        tool_call_id: String,
        content: String,
    },
}

fn build_chat_messages(
    tasks: &[api::Task],
    current_inputs: &[AIAgentInput],
) -> Vec<InternalChatMessage> {
    let mut messages = Vec::new();

    for task in tasks {
        for msg in &task.messages {
            let Some(inner) = &msg.message else { continue };
            match inner {
                api::message::Message::UserQuery(uq) => {
                    if !uq.query.is_empty() {
                        messages.push(InternalChatMessage::User(uq.query.clone()));
                    }
                }
                api::message::Message::AgentOutput(out) => {
                    if !out.text.is_empty() {
                        if let Some(InternalChatMessage::Assistant { content, .. }) =
                            messages.last_mut()
                        {
                            if !content.is_empty() {
                                content.push('\n');
                            }
                            content.push_str(&out.text);
                        } else {
                            messages.push(InternalChatMessage::Assistant {
                                content: out.text.clone(),
                                tool_calls: Vec::new(),
                            });
                        }
                    }
                }
                api::message::Message::ToolCall(tc) => {
                    let (tool_name, tool_args) = decode_local_tool_meta(&msg.server_message_data)
                        .unwrap_or_else(|| reconstruct_tool_call_meta(tc));
                    if let Some(InternalChatMessage::Assistant { tool_calls, .. }) =
                        messages.last_mut()
                    {
                        tool_calls.push((tc.tool_call_id.clone(), tool_name, tool_args));
                    } else {
                        messages.push(InternalChatMessage::Assistant {
                            content: String::new(),
                            tool_calls: vec![(tc.tool_call_id.clone(), tool_name, tool_args)],
                        });
                    }
                }
                api::message::Message::ToolCallResult(tcr) => {
                    let content = if !msg.server_message_data.is_empty() {
                        msg.server_message_data.clone()
                    } else {
                        format_proto_tool_call_result(tcr)
                    };
                    messages.push(InternalChatMessage::ToolResult {
                        tool_call_id: tcr.tool_call_id.clone(),
                        content,
                    });
                }
                _ => {}
            }
        }
    }

    for input in current_inputs {
        match input {
            AIAgentInput::UserQuery { query, context, .. } => {
                let mut full_query = String::new();
                let ctx_summary = format_input_context(context);
                if !ctx_summary.is_empty() {
                    full_query.push_str(&ctx_summary);
                    full_query.push_str("\n\n");
                }
                full_query.push_str(query);
                messages.push(InternalChatMessage::User(full_query));
            }
            AIAgentInput::ActionResult { result, .. } => {
                messages.push(InternalChatMessage::ToolResult {
                    tool_call_id: result.id.to_string(),
                    content: format_action_result(result),
                });
            }
            AIAgentInput::AutoCodeDiffQuery { query, .. }
            | AIAgentInput::CreateNewProject { query, .. } => {
                messages.push(InternalChatMessage::User(query.clone()));
            }
            AIAgentInput::SummarizeConversation { prompt, .. } => {
                messages.push(InternalChatMessage::User(
                    prompt
                        .clone()
                        .unwrap_or_else(|| "Summarize the conversation so far.".to_owned()),
                ));
            }
            _ => {}
        }
    }

    if messages.is_empty() {
        messages.push(InternalChatMessage::User("Continue.".to_owned()));
    }

    messages
}

fn format_input_context(contexts: &[AIAgentContext]) -> String {
    let mut parts = Vec::new();
    for ctx in contexts {
        match ctx {
            AIAgentContext::SelectedText(text) if !text.trim().is_empty() => {
                parts.push(format!("<selected_text>\n{text}\n</selected_text>"));
            }
            AIAgentContext::Block(block) => {
                parts.push(format!(
                    "<terminal_command command={:?} exit_code={}>\n{}\n</terminal_command>",
                    block.command,
                    block.exit_code.value(),
                    block.output
                ));
            }
            _ => {}
        }
    }
    parts.join("\n")
}

fn format_action_result(action_result: &AIAgentActionResult) -> String {
    match &action_result.result {
        AIAgentActionResultType::RequestCommandOutput(cmd_res) => format!("{cmd_res}"),
        AIAgentActionResultType::ReadFiles(read_res) => format!("{read_res}"),
        AIAgentActionResultType::RequestFileEdits(edit_res) => format!("{edit_res}"),
        AIAgentActionResultType::Grep(grep_res) => format!("{grep_res}"),
        AIAgentActionResultType::FileGlob(glob_res) => format!("{glob_res}"),
        AIAgentActionResultType::FileGlobV2(glob_v2_res) => format!("{glob_v2_res}"),
        other => format!("{other}"),
    }
}

fn format_proto_tool_call_result(tcr: &api::message::ToolCallResult) -> String {
    match &tcr.result {
        Some(api::message::tool_call_result::Result::RunShellCommand(cmd)) => {
            if let Some(api::run_shell_command_result::Result::CommandFinished(fin)) = &cmd.result {
                format!("Exit code: {}\nOutput:\n{}", fin.exit_code, fin.output)
            } else {
                #[allow(deprecated)]
                let out = &cmd.output;
                format!("Command: {}\nOutput:\n{}", cmd.command, out)
            }
        }
        Some(api::message::tool_call_result::Result::ReadFiles(rf)) => {
            if let Some(api::read_files_result::Result::AnyFilesSuccess(succ)) = &rf.result {
                let mut out = String::new();
                for f in &succ.files {
                    if let Some(api::any_file_content::Content::TextContent(tc)) = &f.content {
                        out.push_str(&format!("--- {} ---\n{}\n", tc.file_path, tc.content));
                    }
                }
                for fail in &succ.failed_reads {
                    out.push_str(&format!("Error reading {}: {}\n", fail.path, fail.message));
                }
                out
            } else if let Some(api::read_files_result::Result::Error(err)) = &rf.result {
                format!("Error: {}", err.message)
            } else {
                "Read files completed.".to_owned()
            }
        }
        Some(api::message::tool_call_result::Result::ApplyFileDiffs(afd)) => {
            if let Some(api::apply_file_diffs_result::Result::Success(_)) = &afd.result {
                "File changes applied successfully.".to_owned()
            } else if let Some(api::apply_file_diffs_result::Result::Error(err)) = &afd.result {
                format!("Failed to apply file changes: {}", err.message)
            } else {
                "File edits completed.".to_owned()
            }
        }
        Some(api::message::tool_call_result::Result::Grep(grep)) => {
            if let Some(api::grep_result::Result::Success(succ)) = &grep.result {
                let files: Vec<_> = succ
                    .matched_files
                    .iter()
                    .map(|m| m.file_path.as_str())
                    .collect();
                format!("Matched files:\n{}", files.join("\n"))
            } else {
                "Grep completed.".to_owned()
            }
        }
        Some(api::message::tool_call_result::Result::FileGlobV2(glob)) => {
            if let Some(api::file_glob_v2_result::Result::Success(succ)) = &glob.result {
                let files: Vec<_> = succ
                    .matched_files
                    .iter()
                    .map(|m| m.file_path.as_str())
                    .collect();
                format!("Matched files:\n{}", files.join("\n"))
            } else {
                "File glob completed.".to_owned()
            }
        }
        _ => "Tool execution completed.".to_owned(),
    }
}

fn build_persisted_input_messages(inputs: &[AIAgentInput], task_id: &str) -> Vec<api::Message> {
    let mut messages = Vec::new();
    for input in inputs {
        match input {
            AIAgentInput::UserQuery { query, .. } => {
                messages.push(api::Message {
                    id: Uuid::new_v4().to_string(),
                    task_id: task_id.to_owned(),
                    message: Some(api::message::Message::UserQuery(api::message::UserQuery {
                        query: query.clone(),
                        ..Default::default()
                    })),
                    ..Default::default()
                });
            }
            AIAgentInput::ActionResult { result, .. } => {
                let formatted = format_action_result(result);
                messages.push(api::Message {
                    id: Uuid::new_v4().to_string(),
                    task_id: task_id.to_owned(),
                    server_message_data: formatted,
                    message: Some(api::message::Message::ToolCallResult(
                        api::message::ToolCallResult {
                            tool_call_id: result.id.to_string(),
                            result: None,
                            context: None,
                        },
                    )),
                    ..Default::default()
                });
            }
            _ => {}
        }
    }
    messages
}

fn build_tool_definitions(protocol: ProviderProtocol) -> Vec<Value> {
    let raw_tools = vec![
        (
            "run_shell_command",
            "Execute a shell command in the user's terminal and return its output.",
            json!({
                "type": "object",
                "properties": {
                    "command": {
                        "type": "string",
                        "description": "The shell command to execute."
                    },
                    "is_read_only": {
                        "type": "boolean",
                        "description": "True if the command only reads state and makes no modifications."
                    },
                    "is_risky": {
                        "type": "boolean",
                        "description": "True if the command is destructive or risky."
                    }
                },
                "required": ["command"]
            }),
        ),
        (
            "read_files",
            "Read the contents of one or more files from disk.",
            json!({
                "type": "object",
                "properties": {
                    "files": {
                        "type": "array",
                        "items": {
                            "type": "object",
                            "properties": {
                                "name": {
                                    "type": "string",
                                    "description": "Path to the file to read."
                                },
                                "start_line": {
                                    "type": "integer",
                                    "description": "Optional 1-based start line."
                                },
                                "end_line": {
                                    "type": "integer",
                                    "description": "Optional 1-based end line."
                                }
                            },
                            "required": ["name"]
                        }
                    }
                },
                "required": ["files"]
            }),
        ),
        (
            "apply_file_diffs",
            "Create new files or edit existing files using exact search/replace blocks.",
            json!({
                "type": "object",
                "properties": {
                    "summary": {
                        "type": "string",
                        "description": "Brief summary of the file changes."
                    },
                    "diffs": {
                        "type": "array",
                        "items": {
                            "type": "object",
                            "properties": {
                                "file_path": { "type": "string" },
                                "search": { "type": "string" },
                                "replace": { "type": "string" }
                            },
                            "required": ["file_path", "search", "replace"]
                        }
                    },
                    "new_files": {
                        "type": "array",
                        "items": {
                            "type": "object",
                            "properties": {
                                "file_path": { "type": "string" },
                                "content": { "type": "string" }
                            },
                            "required": ["file_path", "content"]
                        }
                    }
                },
                "required": ["summary"]
            }),
        ),
        (
            "grep",
            "Search for regex patterns across files in a directory.",
            json!({
                "type": "object",
                "properties": {
                    "queries": {
                        "type": "array",
                        "items": { "type": "string" },
                        "description": "Regex patterns to search for."
                    },
                    "path": {
                        "type": "string",
                        "description": "Directory or file path to search in."
                    }
                },
                "required": ["queries"]
            }),
        ),
        (
            "file_glob",
            "Find files by glob pattern in a directory.",
            json!({
                "type": "object",
                "properties": {
                    "patterns": {
                        "type": "array",
                        "items": { "type": "string" },
                        "description": "Glob patterns (e.g. ['*.rs', '**/*.toml'])."
                    },
                    "search_dir": {
                        "type": "string",
                        "description": "Directory to search in."
                    }
                },
                "required": ["patterns"]
            }),
        ),
    ];

    raw_tools
        .into_iter()
        .map(|(name, description, parameters)| match protocol {
            ProviderProtocol::OpenaiChatCompletions => json!({
                "type": "function",
                "function": {
                    "name": name,
                    "description": description,
                    "parameters": parameters,
                }
            }),
            ProviderProtocol::OpenaiResponses => json!({
                "type": "function",
                "name": name,
                "description": description,
                "parameters": parameters,
            }),
            ProviderProtocol::AnthropicMessages => json!({
                "name": name,
                "description": description,
                "input_schema": parameters,
            }),
        })
        .collect()
}

fn build_http_request(
    client: &reqwest::Client,
    resolved: &ResolvedProvider,
    system_prompt: &str,
    chat_messages: &[InternalChatMessage],
    tools: &[Value],
) -> reqwest::RequestBuilder {
    let mut req = client
        .post(&resolved.endpoint_url)
        .header("Content-Type", "application/json")
        .header("Accept", "text/event-stream");

    match resolved.protocol {
        ProviderProtocol::OpenaiChatCompletions => {
            if !resolved.api_key.is_empty() {
                req = req.bearer_auth(&resolved.api_key);
            }
            let mut api_messages = Vec::new();
            api_messages.push(json!({
                "role": "system",
                "content": system_prompt,
            }));
            for msg in chat_messages {
                match msg {
                    InternalChatMessage::User(text) => {
                        api_messages.push(json!({
                            "role": "user",
                            "content": text,
                        }));
                    }
                    InternalChatMessage::Assistant {
                        content,
                        tool_calls,
                    } => {
                        if tool_calls.is_empty() {
                            api_messages.push(json!({
                                "role": "assistant",
                                "content": content,
                            }));
                        } else {
                            let tc_json: Vec<Value> = tool_calls
                                .iter()
                                .map(|(id, name, args)| {
                                    json!({
                                        "id": id,
                                        "type": "function",
                                        "function": {
                                            "name": name,
                                            "arguments": args,
                                        }
                                    })
                                })
                                .collect();
                            api_messages.push(json!({
                                "role": "assistant",
                                "content": if content.is_empty() { Value::Null } else { Value::String(content.clone()) },
                                "tool_calls": tc_json,
                            }));
                        }
                    }
                    InternalChatMessage::ToolResult {
                        tool_call_id,
                        content,
                    } => {
                        api_messages.push(json!({
                            "role": "tool",
                            "tool_call_id": tool_call_id,
                            "content": content,
                        }));
                    }
                }
            }
            let body = json!({
                "model": resolved.model_name,
                "messages": api_messages,
                "tools": tools,
                "stream": true,
            });
            req.json(&body)
        }
        ProviderProtocol::AnthropicMessages => {
            if !resolved.api_key.is_empty() {
                req = req
                    .header("x-api-key", &resolved.api_key)
                    .header("Authorization", format!("Bearer {}", resolved.api_key));
            }
            req = req.header("anthropic-version", "2023-06-01");

            let mut api_messages = Vec::new();
            for msg in chat_messages {
                match msg {
                    InternalChatMessage::User(text) => {
                        api_messages.push(json!({
                            "role": "user",
                            "content": text,
                        }));
                    }
                    InternalChatMessage::Assistant {
                        content,
                        tool_calls,
                    } => {
                        let mut blocks = Vec::new();
                        if !content.is_empty() {
                            blocks.push(json!({
                                "type": "text",
                                "text": content,
                            }));
                        }
                        for (id, name, args) in tool_calls {
                            let input_val =
                                serde_json::from_str::<Value>(args).unwrap_or_else(|_| json!({}));
                            blocks.push(json!({
                                "type": "tool_use",
                                "id": id,
                                "name": name,
                                "input": input_val,
                            }));
                        }
                        if !blocks.is_empty() {
                            api_messages.push(json!({
                                "role": "assistant",
                                "content": blocks,
                            }));
                        }
                    }
                    InternalChatMessage::ToolResult {
                        tool_call_id,
                        content,
                    } => {
                        api_messages.push(json!({
                            "role": "user",
                            "content": [{
                                "type": "tool_result",
                                "tool_use_id": tool_call_id,
                                "content": content,
                            }],
                        }));
                    }
                }
            }
            let body = json!({
                "model": resolved.model_name,
                "system": system_prompt,
                "messages": api_messages,
                "tools": tools,
                "max_tokens": 8192,
                "stream": true,
            });
            req.json(&body)
        }
        ProviderProtocol::OpenaiResponses => {
            if !resolved.api_key.is_empty() {
                req = req.bearer_auth(&resolved.api_key);
            }
            let mut input_items = Vec::new();
            for msg in chat_messages {
                match msg {
                    InternalChatMessage::User(text) => {
                        input_items.push(json!({
                            "role": "user",
                            "content": text,
                        }));
                    }
                    InternalChatMessage::Assistant {
                        content,
                        tool_calls,
                    } => {
                        if !content.is_empty() {
                            input_items.push(json!({
                                "role": "assistant",
                                "content": content,
                            }));
                        }
                        for (id, name, args) in tool_calls {
                            input_items.push(json!({
                                "type": "function_call",
                                "call_id": id,
                                "name": name,
                                "arguments": args,
                            }));
                        }
                    }
                    InternalChatMessage::ToolResult {
                        tool_call_id,
                        content,
                    } => {
                        input_items.push(json!({
                            "type": "function_call_output",
                            "call_id": tool_call_id,
                            "output": content,
                        }));
                    }
                }
            }
            let body = json!({
                "model": resolved.model_name,
                "instructions": system_prompt,
                "input": input_items,
                "tools": tools,
                "stream": true,
            });
            req.json(&body)
        }
    }
}

fn split_think_tags(
    chunk: &str,
    in_think: &mut bool,
    buffer: &mut String,
    out_reasoning: &mut String,
    out_text: &mut String,
) {
    buffer.push_str(chunk);
    loop {
        if *in_think {
            if let Some(end_idx) = buffer.find("</think>") {
                out_reasoning.push_str(&buffer[..end_idx]);
                buffer.drain(..end_idx + "</think>".len());
                *in_think = false;
            } else {
                let safe_len = safe_prefix_len_without_partial_tag(buffer, "</think>");
                if safe_len > 0 {
                    out_reasoning.push_str(&buffer[..safe_len]);
                    buffer.drain(..safe_len);
                }
                break;
            }
        } else if let Some(start_idx) = buffer.find("<think>") {
            out_text.push_str(&buffer[..start_idx]);
            buffer.drain(..start_idx + "<think>".len());
            *in_think = true;
        } else {
            let safe_len = safe_prefix_len_without_partial_tag(buffer, "<think>");
            if safe_len > 0 {
                out_text.push_str(&buffer[..safe_len]);
                buffer.drain(..safe_len);
            }
            break;
        }
    }
}

fn safe_prefix_len_without_partial_tag(text: &str, tag: &str) -> usize {
    let max_suffix = (tag.len() - 1).min(text.len());
    for suffix_len in (1..=max_suffix).rev() {
        let start = text.len() - suffix_len;
        if text.is_char_boundary(start) && tag.starts_with(&text[start..]) {
            return start;
        }
    }
    text.len()
}

fn extract_error_from_sse(json_val: &Value) -> Option<String> {
    if let Some(err) = json_val.get("error") {
        if let Some(msg) = err.get("message").and_then(Value::as_str)
            && !msg.is_empty()
        {
            return Some(msg.to_owned());
        }
        if let Some(msg) = err.as_str()
            && !msg.is_empty()
        {
            return Some(msg.to_owned());
        }
    }
    if let Some(base_resp) = json_val.get("base_resp")
        && let Some(status_code) = base_resp.get("status_code").and_then(Value::as_i64)
        && status_code != 0
    {
        let status_msg = base_resp
            .get("status_msg")
            .and_then(Value::as_str)
            .unwrap_or("Unknown provider error");
        return Some(format!("Provider error ({status_code}): {status_msg}"));
    }
    None
}

fn parse_tool_call(name: &str, arguments: &str) -> Option<api::message::tool_call::Tool> {
    let args: Value = serde_json::from_str(arguments).unwrap_or_else(|_| json!({}));
    match name {
        "run_shell_command" => {
            let command = args
                .get("command")
                .and_then(Value::as_str)
                .unwrap_or_default()
                .to_owned();
            if command.is_empty() {
                return None;
            }
            let is_read_only = args
                .get("is_read_only")
                .and_then(Value::as_bool)
                .unwrap_or(false);
            let is_risky = args
                .get("is_risky")
                .and_then(Value::as_bool)
                .unwrap_or(false);
            Some(api::message::tool_call::Tool::RunShellCommand(
                api::message::tool_call::RunShellCommand {
                    command,
                    is_read_only,
                    uses_pager: false,
                    citations: Vec::new(),
                    is_risky,
                    wait_until_complete_value: Some(
                        api::message::tool_call::run_shell_command::WaitUntilCompleteValue::WaitUntilComplete(true),
                    ),
                    ..Default::default()
                },
            ))
        }
        "read_files" => {
            let files_arr = args.get("files").and_then(Value::as_array)?;
            let mut files = Vec::new();
            for item in files_arr {
                let file_name = item
                    .get("name")
                    .or_else(|| item.get("file_path"))
                    .or_else(|| item.get("path"))
                    .and_then(Value::as_str)
                    .unwrap_or_default()
                    .to_owned();
                if file_name.is_empty() {
                    continue;
                }
                let mut line_ranges = Vec::new();
                if let (Some(start), Some(end)) = (
                    item.get("start_line").and_then(Value::as_u64),
                    item.get("end_line").and_then(Value::as_u64),
                ) && start > 0
                    && end >= start
                {
                    line_ranges.push(api::FileContentLineRange {
                        start: start as u32,
                        end: end as u32,
                    });
                }
                files.push(api::message::tool_call::read_files::File {
                    name: file_name,
                    line_ranges,
                });
            }
            if files.is_empty() {
                return None;
            }
            Some(api::message::tool_call::Tool::ReadFiles(
                api::message::tool_call::ReadFiles { files },
            ))
        }
        "apply_file_diffs" => {
            let summary = args
                .get("summary")
                .and_then(Value::as_str)
                .unwrap_or("Edit files")
                .to_owned();
            let diffs = args
                .get("diffs")
                .and_then(Value::as_array)
                .map(|arr| {
                    arr.iter()
                        .filter_map(|d| {
                            let file_path = d.get("file_path")?.as_str()?.to_owned();
                            let search = d.get("search")?.as_str()?.to_owned();
                            let replace = d.get("replace")?.as_str()?.to_owned();
                            Some(api::message::tool_call::apply_file_diffs::FileDiff {
                                file_path,
                                search,
                                replace,
                            })
                        })
                        .collect()
                })
                .unwrap_or_default();
            let new_files = args
                .get("new_files")
                .and_then(Value::as_array)
                .map(|arr| {
                    arr.iter()
                        .filter_map(|f| {
                            let file_path = f.get("file_path")?.as_str()?.to_owned();
                            let content = f.get("content")?.as_str()?.to_owned();
                            Some(api::message::tool_call::apply_file_diffs::NewFile {
                                file_path,
                                content,
                                allow_overwrite: true,
                            })
                        })
                        .collect()
                })
                .unwrap_or_default();
            Some(api::message::tool_call::Tool::ApplyFileDiffs(
                api::message::tool_call::ApplyFileDiffs {
                    summary,
                    diffs,
                    new_files,
                    v4a_updates: Vec::new(),
                    deleted_files: Vec::new(),
                },
            ))
        }
        "grep" => {
            let queries: Vec<String> = args
                .get("queries")
                .and_then(Value::as_array)
                .map(|arr| {
                    arr.iter()
                        .filter_map(|v| v.as_str().map(str::to_owned))
                        .collect()
                })
                .unwrap_or_default();
            if queries.is_empty() {
                return None;
            }
            let path = args
                .get("path")
                .and_then(Value::as_str)
                .unwrap_or(".")
                .to_owned();
            Some(api::message::tool_call::Tool::Grep(
                api::message::tool_call::Grep { queries, path },
            ))
        }
        "file_glob" => {
            let patterns: Vec<String> = args
                .get("patterns")
                .and_then(Value::as_array)
                .map(|arr| {
                    arr.iter()
                        .filter_map(|v| v.as_str().map(str::to_owned))
                        .collect()
                })
                .unwrap_or_default();
            if patterns.is_empty() {
                return None;
            }
            let search_dir = args
                .get("search_dir")
                .or_else(|| args.get("path"))
                .and_then(Value::as_str)
                .unwrap_or(".")
                .to_owned();
            Some(api::message::tool_call::Tool::FileGlobV2(
                api::message::tool_call::FileGlobV2 {
                    patterns,
                    search_dir,
                    max_matches: 100,
                    max_depth: 10,
                    min_depth: 0,
                },
            ))
        }
        _ => None,
    }
}

fn encode_local_tool_meta(name: &str, arguments: &str) -> String {
    json!({
        "name": name,
        "arguments": arguments,
    })
    .to_string()
}

fn decode_local_tool_meta(data: &str) -> Option<(String, String)> {
    let v: Value = serde_json::from_str(data).ok()?;
    let name = v.get("name")?.as_str()?.to_owned();
    let arguments = v.get("arguments")?.as_str()?.to_owned();
    Some((name, arguments))
}

fn reconstruct_tool_call_meta(tc: &api::message::ToolCall) -> (String, String) {
    match &tc.tool {
        Some(api::message::tool_call::Tool::RunShellCommand(cmd)) => (
            "run_shell_command".to_owned(),
            json!({ "command": cmd.command }).to_string(),
        ),
        Some(api::message::tool_call::Tool::ReadFiles(rf)) => {
            let files: Vec<_> = rf.files.iter().map(|f| json!({ "name": f.name })).collect();
            (
                "read_files".to_owned(),
                json!({ "files": files }).to_string(),
            )
        }
        Some(api::message::tool_call::Tool::ApplyFileDiffs(afd)) => (
            "apply_file_diffs".to_owned(),
            json!({ "summary": afd.summary }).to_string(),
        ),
        Some(api::message::tool_call::Tool::Grep(grep)) => (
            "grep".to_owned(),
            json!({ "queries": grep.queries, "path": grep.path }).to_string(),
        ),
        Some(api::message::tool_call::Tool::FileGlobV2(glob)) => (
            "file_glob".to_owned(),
            json!({ "patterns": glob.patterns, "search_dir": glob.search_dir }).to_string(),
        ),
        _ => ("tool".to_owned(), "{}".to_owned()),
    }
}

fn make_init_event(request_id: &str, conversation_id: &str) -> api::ResponseEvent {
    api::ResponseEvent {
        r#type: Some(api::response_event::Type::Init(
            api::response_event::StreamInit {
                request_id: request_id.to_owned(),
                conversation_id: conversation_id.to_owned(),
                run_id: String::new(),
            },
        )),
    }
}

fn make_client_actions_event(actions: Vec<api::ClientAction>) -> api::ResponseEvent {
    api::ResponseEvent {
        r#type: Some(api::response_event::Type::ClientActions(
            api::response_event::ClientActions { actions },
        )),
    }
}

fn emit_text_delta(
    task_id: &str,
    text_message_id: &mut Option<String>,
    text: String,
) -> api::ResponseEvent {
    if let Some(msg_id) = text_message_id.as_ref() {
        make_client_actions_event(vec![api::ClientAction {
            action: Some(api::client_action::Action::AppendToMessageContent(
                api::client_action::AppendToMessageContent {
                    task_id: task_id.to_owned(),
                    message: Some(api::Message {
                        id: msg_id.clone(),
                        task_id: task_id.to_owned(),
                        message: Some(api::message::Message::AgentOutput(
                            api::message::AgentOutput { text },
                        )),
                        ..Default::default()
                    }),
                    mask: Some(prost_types::FieldMask {
                        paths: vec!["agent_output.text".to_owned()],
                    }),
                },
            )),
        }])
    } else {
        let msg_id = Uuid::new_v4().to_string();
        *text_message_id = Some(msg_id.clone());
        make_client_actions_event(vec![api::ClientAction {
            action: Some(api::client_action::Action::AddMessagesToTask(
                api::client_action::AddMessagesToTask {
                    task_id: task_id.to_owned(),
                    messages: vec![api::Message {
                        id: msg_id,
                        task_id: task_id.to_owned(),
                        message: Some(api::message::Message::AgentOutput(
                            api::message::AgentOutput { text },
                        )),
                        ..Default::default()
                    }],
                },
            )),
        }])
    }
}

fn emit_reasoning_delta(
    task_id: &str,
    reasoning_message_id: &mut Option<String>,
    reasoning: String,
) -> api::ResponseEvent {
    if let Some(msg_id) = reasoning_message_id.as_ref() {
        make_client_actions_event(vec![api::ClientAction {
            action: Some(api::client_action::Action::AppendToMessageContent(
                api::client_action::AppendToMessageContent {
                    task_id: task_id.to_owned(),
                    message: Some(api::Message {
                        id: msg_id.clone(),
                        task_id: task_id.to_owned(),
                        message: Some(api::message::Message::AgentReasoning(
                            api::message::AgentReasoning {
                                reasoning,
                                ..Default::default()
                            },
                        )),
                        ..Default::default()
                    }),
                    mask: Some(prost_types::FieldMask {
                        paths: vec!["agent_reasoning.reasoning".to_owned()],
                    }),
                },
            )),
        }])
    } else {
        let msg_id = Uuid::new_v4().to_string();
        *reasoning_message_id = Some(msg_id.clone());
        make_client_actions_event(vec![api::ClientAction {
            action: Some(api::client_action::Action::AddMessagesToTask(
                api::client_action::AddMessagesToTask {
                    task_id: task_id.to_owned(),
                    messages: vec![api::Message {
                        id: msg_id,
                        task_id: task_id.to_owned(),
                        message: Some(api::message::Message::AgentReasoning(
                            api::message::AgentReasoning {
                                reasoning,
                                ..Default::default()
                            },
                        )),
                        ..Default::default()
                    }],
                },
            )),
        }])
    }
}

fn make_finished_event(usage_tokens: Option<(u32, u32)>) -> api::ResponseEvent {
    let token_usage = usage_tokens
        .map(|(input_tok, output_tok)| {
            vec![api::response_event::stream_finished::TokenUsage {
                total_input: input_tok,
                output: output_tok,
                ..Default::default()
            }]
        })
        .unwrap_or_default();

    api::ResponseEvent {
        r#type: Some(api::response_event::Type::Finished(
            api::response_event::StreamFinished {
                reason: Some(api::response_event::stream_finished::Reason::Done(
                    api::response_event::stream_finished::Done {},
                )),
                token_usage,
                ..Default::default()
            },
        )),
    }
}
