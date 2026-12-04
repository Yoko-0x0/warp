use std::sync::RwLock;

#[derive(Debug, Clone, Copy, PartialEq, Eq, Default)]
pub enum ActiveLocale {
    #[default]
    En,
    Es,
    ZhCn,
    Ja,
    Ru,
}

impl ActiveLocale {
    pub fn from_tag(tag: &str) -> Self {
        let normalized = tag.trim().to_ascii_lowercase();
        if normalized.starts_with("es") {
            Self::Es
        } else if normalized.starts_with("zh") {
            Self::ZhCn
        } else if normalized.starts_with("ja") {
            Self::Ja
        } else if normalized.starts_with("ru") {
            Self::Ru
        } else {
            Self::En
        }
    }

    pub fn as_str(self) -> &'static str {
        match self {
            Self::En => "en",
            Self::Es => "es",
            Self::ZhCn => "zh-CN",
            Self::Ja => "ja",
            Self::Ru => "ru",
        }
    }
}

static CURRENT_LOCALE: RwLock<ActiveLocale> = RwLock::new(ActiveLocale::En);

fn detect_system_locale() -> ActiveLocale {
    for var in ["LC_ALL", "LC_MESSAGES", "LANG"] {
        if let Ok(val) = std::env::var(var)
            && !val.trim().is_empty()
        {
            return ActiveLocale::from_tag(&val);
        }
    }
    ActiveLocale::En
}

pub fn init(saved_language: Option<&str>) {
    match saved_language {
        Some(lang) if !lang.is_empty() && lang != "system" => {
            set_locale(lang);
        }
        _ => {
            reset_to_system_locale();
        }
    }
}

pub fn set_locale(lang: &str) -> bool {
    let locale = ActiveLocale::from_tag(lang);
    if let Ok(mut guard) = CURRENT_LOCALE.write() {
        *guard = locale;
        true
    } else {
        false
    }
}

pub fn reset_to_system_locale() {
    let locale = detect_system_locale();
    if let Ok(mut guard) = CURRENT_LOCALE.write() {
        *guard = locale;
    }
}

#[allow(dead_code)]
pub fn current_locale() -> String {
    CURRENT_LOCALE
        .read()
        .map(|guard| guard.as_str().to_owned())
        .unwrap_or_else(|_| "en".to_owned())
}

#[allow(dead_code)]
pub fn translate<'a>(key: &str, fallback: &'a str) -> &'a str {
    let locale = CURRENT_LOCALE.read().map(|g| *g).unwrap_or(ActiveLocale::En);
    match (locale, key) {
        (ActiveLocale::Es, "settings-appearance") => "Apariencia",
        (ActiveLocale::Es, "settings-language") => "Idioma",
        (ActiveLocale::Es, "settings-display-language") => "Idioma de la interfaz",
        (ActiveLocale::Es, "settings-themes") => "Temas",
        (ActiveLocale::ZhCn, "settings-appearance") => "外观",
        (ActiveLocale::ZhCn, "settings-language") => "语言",
        (ActiveLocale::ZhCn, "settings-display-language") => "显示语言",
        (ActiveLocale::ZhCn, "settings-themes") => "主题",
        (ActiveLocale::Ja, "settings-appearance") => "外観",
        (ActiveLocale::Ja, "settings-language") => "言語",
        (ActiveLocale::Ja, "settings-display-language") => "表示言語",
        (ActiveLocale::Ja, "settings-themes") => "テーマ",
        (ActiveLocale::Ru, "settings-appearance") => "Внешний вид",
        (ActiveLocale::Ru, "settings-language") => "Язык",
        (ActiveLocale::Ru, "settings-display-language") => "Язык интерфейса",
        (ActiveLocale::Ru, "settings-themes") => "Темы",
        _ => fallback,
    }
}
