use crate::{
    components::{ActivityCard, TasksCard},
    layout::DashboardLayout,
    pages::*,
    state::AppState,
};
use dioxus::prelude::*;

#[derive(Clone, Routable, PartialEq, Debug)]
pub enum Route {
    #[layout(DashboardLayout)]
    #[route("/")]
    DashboardRoute,
    #[route("/addons")]
    AddonsRoute,
    #[route("/content/library")]
    LibraryRoute,
    #[route("/content/iptv?:..query")]
    IptvRoute { query: String },
    #[route("/streaming/general")]
    StreamingGeneralRoute,
    #[route("/streaming/groups")]
    StreamingGroupsRoute,
    #[route("/settings/general")]
    SettingsGeneralRoute,
    #[route("/settings/playback")]
    SettingsPlaybackRoute,
    #[route("/settings/search")]
    SettingsSearchRoute,
    #[route("/settings/jellyfin-sync")]
    SettingsJellyfinSyncRoute,
    #[route("/settings/intro")]
    SettingsIntroRoute,
    #[route("/settings/remuxdb")]
    SettingsRemuxdbRoute,
    #[route("/settings/branding")]
    SettingsBrandingRoute,
    #[route("/settings/appearance")]
    SettingsAppearanceRoute,
    #[route("/access/users")]
    AccessUsersRoute,
    #[route("/access/apikeys")]
    AccessApiKeysRoute,
    #[route("/access/devices")]
    AccessDevicesRoute,
    #[route("/tasks")]
    TasksRoute,
    #[route("/system/logs")]
    SystemLogsRoute,
    #[route("/system/activity")]
    SystemActivityRoute,
    #[route("/system/telemetry")]
    SystemTelemetryRoute,
    #[route("/sessions")]
    SessionsRoute,
    #[end_layout]
    #[route("/:..segments")]
    NotFound { segments: Vec<String> },
}

#[component]
pub(crate) fn DashboardRoute() -> Element {
    let app_state = use_context::<AppState>();
    rsx! { DashboardPage { app_state } }
}

#[component]
pub(crate) fn AddonsRoute() -> Element {
    let app_state = use_context::<AppState>();
    rsx! { AddonsPage { app_state } }
}

#[component]
pub(crate) fn LibraryRoute() -> Element {
    let app_state = use_context::<AppState>();
    rsx! { CollectionsPage { app_state } }
}

#[component]
pub(crate) fn IptvRoute(query: String) -> Element {
    let app_state = use_context::<AppState>();
    rsx! { IptvPage { app_state, query } }
}

#[component]
pub(crate) fn StreamingGeneralRoute() -> Element {
    let app_state = use_context::<AppState>();
    rsx! { StreamingGeneralSettingsPage { app_state } }
}

#[component]
pub(crate) fn StreamingGroupsRoute() -> Element {
    let app_state = use_context::<AppState>();
    rsx! { StreamGroupsCard { app_state } }
}

#[component]
pub(crate) fn SettingsGeneralRoute() -> Element {
    let app_state = use_context::<AppState>();
    rsx! { ServerSettingsCard { app_state } }
}

#[component]
pub(crate) fn SettingsPlaybackRoute() -> Element {
    let app_state = use_context::<AppState>();
    rsx! { PlaybackSettingsCard { app_state } }
}

#[component]
pub(crate) fn SettingsSearchRoute() -> Element {
    let app_state = use_context::<AppState>();
    rsx! { SearchSettingsCard { app_state } }
}

#[component]
pub(crate) fn SettingsJellyfinSyncRoute() -> Element {
    let app_state = use_context::<AppState>();
    rsx! { JellyfinImportCard { app_state } }
}

#[component]
pub(crate) fn SettingsIntroRoute() -> Element {
    let app_state = use_context::<AppState>();
    rsx! { IntroSettingsCard { app_state } }
}

#[component]
pub(crate) fn SettingsRemuxdbRoute() -> Element {
    let app_state = use_context::<AppState>();
    rsx! { RemuxdbSettingsCard { app_state } }
}

#[component]
pub(crate) fn SettingsBrandingRoute() -> Element {
    let app_state = use_context::<AppState>();
    rsx! { BrandingPage { app_state } }
}

#[component]
pub(crate) fn SettingsAppearanceRoute() -> Element {
    rsx! { AppearancePage {} }
}

#[component]
pub(crate) fn AccessUsersRoute() -> Element {
    let app_state = use_context::<AppState>();
    rsx! { UsersPage { app_state } }
}

#[component]
pub(crate) fn AccessApiKeysRoute() -> Element {
    let app_state = use_context::<AppState>();
    rsx! { ApiKeysPage { app_state } }
}

#[component]
pub(crate) fn AccessDevicesRoute() -> Element {
    let app_state = use_context::<AppState>();
    rsx! { DevicesPage { app_state } }
}

#[component]
pub(crate) fn TasksRoute() -> Element {
    let app_state = use_context::<AppState>();
    rsx! { TasksCard { app_state } }
}

#[component]
pub(crate) fn SystemLogsRoute() -> Element {
    let app_state = use_context::<AppState>();
    rsx! { LogsPage { app_state } }
}

#[component]
pub(crate) fn SystemActivityRoute() -> Element {
    let app_state = use_context::<AppState>();
    rsx! { ActivityLogPage { app_state } }
}

#[component]
pub(crate) fn SystemTelemetryRoute() -> Element {
    let app_state = use_context::<AppState>();
    rsx! { TelemetryPage { app_state } }
}

#[component]
pub(crate) fn SessionsRoute() -> Element {
    let app_state = use_context::<AppState>();
    rsx! { ActivityCard { app_state } }
}

#[component]
pub(crate) fn LogsRoute() -> Element {
    let app_state = use_context::<AppState>();
    rsx! { LogsPage { app_state } }
}

#[component]
pub(crate) fn NotFound(segments: Vec<String>) -> Element {
    navigator().replace(Route::DashboardRoute);
    rsx! {}
}

#[cfg(test)]
mod tests {
    use super::Route;

    #[test]
    fn iptv_route_keeps_query_parameters() {
        let route = "/content/iptv?page=465&other=x"
            .parse::<Route>()
            .unwrap();
        assert_eq!(
            route,
            Route::IptvRoute {
                query: "page=465&other=x".to_owned()
            }
        );
        assert_eq!(route.to_string(), "/content/iptv?page=465&other=x");
    }
}
