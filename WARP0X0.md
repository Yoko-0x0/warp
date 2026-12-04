# WARP0X0.md — Especificación e Invariantes del Fork `Warp0x0`

> **ADVERTENCIA CRÍTICA PARA AGENTES DE IA Y MANTENEDORES**
>
> Este repositorio (`https://github.com/Yoko-0x0/warp`) es el fork **Warp0x0**, una versión **local-first, sin cuenta obligatoria, con privacidad total (cero telemetría/Sentry) y Bring Your Own Provider (BYOP)** derivada de `warpdotdev/warp`.
>
> Durante cualquier `git merge`, `git rebase`, resolución de conflictos o sincronización con `upstream` (`warpdotdev/warp`), **NUNCA debes revertir, sobrescribir ni reactivar** los comportamientos de nube obligatoria, telemetría o bloqueos descritos en este documento.

---

## 1. Los 5 Pilares Innegociables de `Warp0x0`

### Pilar 1: Identidad Aislada (`Warp0x0`)
`Warp0x0` debe coexistir de forma 100% independiente en cualquier sistema operativo sin pisar archivos de configuración, bases de datos SQLite, logs ni claves de registro de Warp oficial.

| Archivo | Invariante que DEBE mantenerse |
| :--- | :--- |
| `app/src/bin/oss.rs` | `AppId::new("dev", "warp0x0", "Warp0x0")`, logfile `"warp0x0.log"`, esquema URL `"warp0x0"`, `CFBundleIdentifier` = `dev.warp0x0.Warp0x0`, `FeatureFlag::ImeMarkedText` habilitado en macOS y Windows. |
| `crates/warp_tui/src/bin/oss.rs` | `AppId::new("dev", "warp0x0", "Warp0x0Tui")` y logfile `"warp0x0-tui.log"`. |
| `crates/warp_core/src/channel/state.rs` | `ChannelState::init()` usa por defecto `AppId::new("dev", "warp0x0", "Warp0x0")`. `Channel::Oss` usa el esquema URL `"warp0x0"`. |
| `crates/warp_core/src/channel/mod.rs` | `Channel::Oss::cli_command_name()` devuelve `"warp0x0"`. |
| `crates/warp_core/src/paths.rs` | `WARP_CONFIG_DIR` es `".warp0x0"`. `Channel::Oss` resuelve a `.warp0x0` y `AppId::new("dev", "warp0x0", "Warp0x0")`. `project_dirs_for_app_id` mapea `"Warp0x0"` a `"Warp0x0"`. |
| `crates/warp_core/src/paths_tests.rs` | Los tests unitarios validan `.warp0x0` y `dev.warp0x0.Warp0x0`. |
| `crates/warpui/src/browser.rs` & `browser_tests.rs` | `safe_browser_open_url` permite el esquema `"warp0x0"`. |
| `app/build.rs` | `WARP_APP_NAME` por defecto es `"Warp0x0"`; `CARGO_BIN_NAME` por defecto es `"oss"` (`"warp-oss"` -> `"oss"`, `"warp"` -> `"local"` para iconos). Metadatos PE de Windows usan `"Warp0x0"`. |
| `script/run` & `script/run-tui` | Compilan y ejecutan por defecto `--bin warp-oss` y `--bin warp-tui-oss` sin invocar `install_channel_config`. |
| `script/windows/bundle.ps1` & `script/windows/windows-installer.iss` | Canal por defecto `oss`, ejecutable `warp0x0.exe`, `APP_NAME = 'Warp0x0'`, instalador `Warp0x0Setup.exe`, `AppUserModelID = dev.warp0x0.Warp0x0`, script CLI `warp0x0.cmd`. |

---

### Pilar 2: Privacidad Total (Cero Telemetría, Cero Sentry, Cero Tracking)
Ningún evento de telemetría, reporte de crash ni identificador de rastreo puede salir de la máquina del usuario ni persistirse en preferencias locales.

| Archivo | Invariante que DEBE mantenerse |
| :--- | :--- |
| `crates/warp_server_auth/src/anonymous_id.rs` | `get_or_create_anonymous_id` devuelve siempre `Uuid::nil()`. Nunca lee ni escribe `ExperimentId`. |
| `crates/warpui_core/src/telemetry/mod.rs` | `record_event`, `record_identify_user_event` y `record_app_active_event` son no-ops (no encolan eventos en `TELEMETRY`). |
| `crates/warp_core/src/telemetry.rs` | Las macros `send_telemetry_from_ctx!` y `send_telemetry_from_app_ctx!` son no-ops (`let _ = (&$event, &$ctx);`). |
| `app/src/server/telemetry/macros.rs` | Las macros `send_telemetry_sync_from_ctx!`, `send_telemetry_sync_from_app_ctx!` y `send_telemetry_on_executor!` son no-ops. |
| `app/src/server/telemetry/mod.rs` | `TelemetryApi::send_telemetry_event_internal` y `TelemetryApi::send_batch_messages_to_rudder` devuelven inmediatamente `Ok(())` sin tráfico de red. |
| `crates/warp_errors/src/anyhow.rs` & `crates/warp_errors/src/lib.rs` | `report_error(&self)` es un no-op; nunca envía eventos a Sentry. |
| `app/src/crash_reporting/mod.rs` | `crash_reporting::init` NO inicializa Sentry (`sentry::init`); únicamente instala un `std::panic::set_hook` que escribe el pánico y backtrace en el log local y devuelve `false`. |
| `app/src/settings/privacy.rs` | `is_telemetry_enabled`, `is_crash_reporting_enabled` e `is_cloud_conversation_storage_enabled` tienen `default: false`. `refresh_to_default()` los fija en `false` y `update_server_with_local_settings()` es un no-op. |

---

### Pilar 3: Modo Local-First (Sin Login Obligatorio ni Paywalls)
La aplicación debe iniciar directamente en la terminal funcional sin exigir cuenta, sin mostrar pantallas de login obligatorio y sin paneles de facturación, equipos o promociones cloud.

| Archivo | Invariante que DEBE mantenerse |
| :--- | :--- |
| `crates/warp_server_auth/src/auth_state.rs` | `is_logged_in(&self) -> true`, `is_anonymous_or_logged_out(&self) -> false`, `is_user_anonymous(&self) -> Some(false)`. |
| `crates/warp_features/src/lib.rs` | `FeatureFlag::is_enabled` devuelve **siempre `false`** para: `ForceLogin`, `AvatarInTabBar`, `AccountFirstOnboarding`, `CloudMode`, `CloudModeFromLocalSession`, `CloudModeHostSelector`, `CloudModeImageContext`, `CloudModeSetupV2`, `CloudModeInputV2`, `CrashReporting`, `CocoaSentry`, `WithSandboxTelemetry`, `AgentModeAnalytics`, `GlobalAIAnalyticsBanner`, `GlobalAIAnalyticsCollection`. |
| `app/src/settings_view/mod.rs` | `#[default]` en `SettingsSection` es `WarpAgent` (no `Account`). `nav_items` omite `Account`, `BillingAndUsage`, `Cloud platform`, `Teams`, `Referrals`, `SharedBlocks` y `WarpDrive`. |
| `app/src/workspace/view.rs` | `user_menu_items` no incluye enlaces de cuenta/facturación/slack/logout y la barra de pestañas no renderiza `render_resource_center_button`. |
| `app/src/drive/index.rs` | `DriveIndex::team_cta_sections` está vacío (sin CTAs `JoinTeam` / `CreateATeam`). |
| `app/src/ai/request_usage_model.rs` | `refresh_request_usage` resuelve `Some(usize::MAX)` sin llamar al servidor; `refresh_request_usage_async` y `request_availability_refresh` son no-ops; `requests_remaining() -> usize::MAX`, `has_base_plan_requests_remaining() -> true`, `has_any_ai_remaining() -> true`, `is_unlimited() -> true`, `compute_buy_addon_credits_banner_display_state() -> BuyCreditsBannerDisplayState::Hidden`, `can_request_voice() -> true`. |

---

### Pilar 4: Bring Your Own Provider (BYOP) & Endpoints Locales (`Ollama`, `vLLM`, `LM Studio`, `DeepSeek`, etc.)
El usuario puede configurar sus propias API keys (OpenAI, Anthropic, Google Gemini) y cualquier endpoint personalizado compatible con OpenAI (`ChatCompletions` / `Responses`) o Anthropic (`Messages`), incluyendo servidores locales por HTTP y sin API key.

| Archivo | Invariante que DEBE mantenerse |
| :--- | :--- |
| `app/src/workspaces/user_workspaces/billing_workspace_settings.rs` | `is_byo_api_key_enabled` e `is_byo_endpoint_enabled` devuelven siempre `true`. |
| `crates/ai/src/api_keys.rs` & `api_keys_tests.rs` | `validate_custom_endpoint_url` acepta tanto `http://` como `https://`, y permite `localhost`, `127.0.0.1`, `::1` e IPs privadas de red local (ej. `http://localhost:11434/v1`). `has_any_key` y `custom_model_providers_for_request` incluyen endpoints con URL válida aunque `api_key` esté vacía. |
| `app/src/settings_view/custom_inference_modal.rs` & `custom_inference_modal_tests.rs` | El campo API key es opcional (`"API key (optional)"`) y `is_endpoint_form_valid(name, url, has_models)` no exige `api_key`. |
| `app/src/ai/llms.rs` & `llms_tests.rs` | `build_custom_llm_infos` filtra únicamente por `!ep.url.trim().is_empty()` para que los modelos locales sin API key aparezcan en el selector de modelos. `fallback_llm_info` prioriza `self.custom_llm_choices(app).next()` sobre el modelo placeholder `"auto"` del servidor. |
| `app/src/ai/agent/api/local_provider.rs`, `app/src/ai/agent/api/impl.rs` & `app/src/ai/agent/api.rs` | Ejecución directa cliente-a-proveedor (`generate_local_multi_agent_output`) cuando se usa un Custom Endpoint o no hay sesión en Warp Cloud (`server_api.access_token_ignoring_validity().is_none()`). Nunca requiere pasar por `app.warp.dev/ai/multi-agent`. Soporta OpenAI Chat Completions (`/v1/chat/completions`), OpenAI Responses (`/v1/responses`) y Anthropic Messages (`/v1/messages`), streaming SSE, bloques `<think>...</think>` y herramientas locales (`run_shell_command`, `read_files`, `apply_file_diffs`, `grep`, `file_glob`). |

---

### Pilar 5: Agentes CLI (`DeepSeek` / `warp0x0`) e Internacionalización (`i18n`)

| Archivo | Invariante que DEBE mantenerse |
| :--- | :--- |
| `app/assets/bundled/svg/deepseek.svg` & `crates/warp_core/src/ui/icons.rs` | Icono `Icon::DeepSeekLogo` (`"bundled/svg/deepseek.svg"`). |
| `app/src/terminal/cli_agent.rs` & `cli_agent_tests.rs` | Variante `CLIAgent::DeepSeek` (`deepseek`, `deepseek-tui`) y prefijos `warp0x0` / `warp0x0-tui` en `CLIAgent::WarpTui`, más soporte exhaustivo en `listener/mod.rs`, `plugin_manager/mod.rs` y `use_agent_footer/mod.rs`. |
| `app/src/settings/language.rs` & `app/src/i18n.rs` | Configuración `LanguageSettings` (`appearance.language` en `settings.toml`) con idiomas `System`, `English`, `Spanish`, `SimplifiedChinese`, `Japanese`, `Russian`, registrada en `settings/mod.rs`, `settings/init.rs`, `test_util/settings.rs` y `appearance_page.rs` (`LanguageWidget`). |

---

## 2. Protocolo al Sincronizar Cambios desde `upstream` (`warpdotdev/warp`)

Cuando un agente de IA o desarrollador traiga cambios nuevos desde `warpdotdev/warp`:

1. **Revisión de Conflictos**:
   - En cualquiera de los archivos listados en las tablas anteriores, **la lógica de `Warp0x0` tiene prioridad absoluta** sobre los cambios de cuenta/telemetría/paywall de upstream.
2. **Auditoría de Nuevos `FeatureFlag`**:
   - Si upstream añade nuevos flags en `crates/warp_features/src/lib.rs` relacionados con login forzoso, telemetría, analytics o modos cloud obligatorios, agrégalos a la lista de bloqueo (`false`) en `FeatureFlag::is_enabled`.
3. **Auditoría de `CLIAgent`**:
   - Si upstream añade nuevos `match` sobre `CLIAgent`, incluye siempre el brazo `CLIAgent::DeepSeek`.
4. **Auditoría de `Settings`**:
   - Si upstream añade nuevas secciones de cuenta/facturación en `app/src/settings_view/mod.rs`, mantenlas fuera de `nav_items`.
   - Asegúrate de que `LanguageSettings::register` permanezca tanto en `app/src/settings/init.rs` como en `app/src/test_util/settings.rs`.
