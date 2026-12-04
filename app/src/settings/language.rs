use enum_iterator::Sequence;
use serde::{Deserialize, Serialize};
use settings::macros::define_settings_group;
use settings::{SettingSurfaces, SupportedPlatforms, SyncToCloud};

/// Display language for the application UI.
#[derive(
    Default,
    Debug,
    Clone,
    Copy,
    PartialEq,
    Eq,
    Serialize,
    Deserialize,
    Sequence,
    schemars::JsonSchema,
    settings_value::SettingsValue,
)]
#[schemars(
    description = "Display language for the application UI.",
    rename_all = "snake_case"
)]
pub enum Language {
    #[default]
    #[schemars(description = "System default")]
    System,
    #[schemars(description = "English")]
    English,
    #[schemars(description = "Spanish")]
    Spanish,
    #[schemars(description = "Simplified Chinese")]
    SimplifiedChinese,
    #[schemars(description = "Japanese")]
    Japanese,
    #[schemars(description = "Russian")]
    Russian,
}

impl std::fmt::Display for Language {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        match self {
            Language::System => write!(f, "System default"),
            Language::English => write!(f, "English"),
            Language::Spanish => write!(f, "Español"),
            Language::SimplifiedChinese => write!(f, "简体中文"),
            Language::Japanese => write!(f, "日本語"),
            Language::Russian => write!(f, "Русский"),
        }
    }
}

impl Language {
    pub fn to_locale_str(self) -> Option<&'static str> {
        match self {
            Language::System => None,
            Language::English => Some("en"),
            Language::Spanish => Some("es"),
            Language::SimplifiedChinese => Some("zh-CN"),
            Language::Japanese => Some("ja"),
            Language::Russian => Some("ru"),
        }
    }
}

define_settings_group!(LanguageSettings, settings: [
    language: LanguageState {
        type: Language,
        default: Language::System,
        supported_platforms: SupportedPlatforms::ALL,
        sync_to_cloud: SyncToCloud::Never,
        surface: SettingSurfaces::GUI,
        private: false,
        storage_key: "Language",
        toml_path: "appearance.language",
        description: "Display language for the application UI.",
    },
]);
