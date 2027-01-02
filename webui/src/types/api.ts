import type { PermissionCode } from '@/auth/generated-permissions'

export interface CurrentUser {
  id: number
  username: string
  display_name: string
  status: 'active' | 'disabled'
  is_owner: boolean
  roles: string[]
  permissions: PermissionCode[]
}

export interface RoleSummary {
  id: number
  code: string
  name: string
  description: string
  kind: 'system' | 'custom'
  protected: boolean
  active: boolean
  permissions: PermissionCode[]
  user_count: number
}

export interface UserSummary {
  id: number
  username: string
  display_name: string
  status: 'active' | 'disabled'
  is_owner: boolean
  roles: RoleSummary[]
  authorization_rules: AuthorizationRule[]
  last_login_at: string | null
  created_at: string
}

export interface AuthorizationRule {
  permission_code: PermissionCode
  effect: 'allow' | 'deny'
  resource_type: '' | 'media_library' | 'downloader' | 'site'
  resource_id: string
}

export type ResourceAccessScope = 'downloader_use' | 'site_search' | 'library_read' | 'library_ingest'
export type ResourceAccessMode = 'all' | 'allowlist' | 'denylist'
export type AuthorizationResourceType = Exclude<AuthorizationRule['resource_type'], ''>

export interface ResourceAccessPolicy {
  scope: ResourceAccessScope
  mode: ResourceAccessMode
  resource_ids: string[]
}

export interface UserResourceAccess {
  revision: number
  policies: ResourceAccessPolicy[]
}

export interface ResourceAccessOption {
  id: string
  name: string
  type: string
  status: string
  deleted: boolean
  effective_allowed: boolean
  can_grant: boolean
  denial_reason: string
}

export interface ResourceAccessOptions {
  revision: number
  scopes: {
    scope: ResourceAccessScope
    resource_type: AuthorizationResourceType
    options: ResourceAccessOption[]
  }[]
}

export interface PermissionDefinition {
  code: PermissionCode
  module: string
  name: string
  description: string
  risk: 'normal' | 'sensitive' | 'destructive'
  deprecated_at: string | null
}

export interface ListResponse<T> { list: T[]; total: number }

export interface ScheduleAction { code: string; name: string; target_type: 'media_library' | 'follow' | 'connection' | 'system' }
export interface ScheduleDefinition {
  id: string; owner_id: number; name: string; action_type: string; target_type: string; target_id: string; cron_expression: string; timezone: string; enabled: boolean
  misfire_policy: 'skip' | 'run_once'; overlap_policy: 'skip' | 'queue'; max_retries: number; retry_delay_seconds: number; max_runtime_seconds: number
  next_run_at: string | null; last_run_at: string | null; last_status: string; last_error_code: string; revision: number; created_at: string; updated_at: string
}
export interface ScheduleRun { id: string; schedule_id: string; job_id?: string; scheduled_at: string; status: string; attempt: number; error_code: string; started_at?: string; finished_at?: string }

export interface ConnectionSummary {
  id: number; name: string; provider: 'pan115' | 'emby' | string; endpoint: string; enabled: boolean; credential_configured: boolean; recycle_password_configured: boolean
  recycle_cleanup_enabled: boolean; recycle_cleanup_cron: string; recycle_cleanup_next_run_at: string | null; recycle_cleanup_last_run_at: string | null
  recycle_cleanup_last_status: 'idle' | 'succeeded' | 'failed'; recycle_cleanup_last_error_code: string
  account: { id: string; name: string; vip: boolean; used_bytes: number | null; total_bytes: number | null }
  health: { status: 'unknown' | 'online' | 'offline'; error_code: string; last_checked_at: string | null }
  revision: number; created_at: string; updated_at: string
}

export interface EmbyGatewaySummary {
  connection_id: number
  public_id: string
  alias: string
  enabled: boolean
  external_player_enabled: boolean
  fanart_enabled: boolean
  base_url: string
  revision: number
}

export interface EmbyManagementSummary {
  connection_id: number
  server_name: string
  version: string
  library_count: number | null
  movie_count: number | null
  series_count: number | null
  episode_count: number | null
  status: 'ready' | 'partial'
  error_code: string
  checked_at: string
}

export interface MediaServerLibrarySummary {
  id: string
  name: string
  content_type: string
}

export interface MediaServerRefreshTargetSummary {
  id: number
  library_id: number
  connection_id: number
  upstream_library_name: string
  enabled: boolean
  desired_revision: number
  successful_revision: number
  last_job_id: string | null
  last_status: string
  last_error_code: string
  last_attempt_at: string | null
  last_successful_at: string | null
  revision: number
  created_at: string
  updated_at: string
}

export interface PlayerDeviceSummary {
  id: string
  name: string
  client_kind: string
  created_at: string
  last_seen_at: string
  idle_expires_at: string
  absolute_expires_at: string
}

export interface StorageCapabilities {
  network_drive: boolean; directory_list: boolean; watch: boolean
  native_offline_download: boolean; temporary_direct_url: boolean; signed_proxy: boolean; small_file_upload?: boolean; change_cursor: boolean
}
export interface StorageProbe { exists: boolean; readable: boolean; available: boolean; free_bytes: number | null; total_bytes: number | null; last_checked_at: string; error_code: string }
export interface StorageSummary {
  id: number; name: string; type: string; root_path: string; root_display_path?: string; connection_id: number | null; enabled: boolean
  capabilities: StorageCapabilities; probe: StorageProbe; created_at: string; updated_at: string
}

export interface DirectoryItem {
  name: string
  location: string
  token?: string
  selection_token?: string
  selectable: boolean
  enterable: boolean
  unavailable_reason?: 'link_not_allowed' | 'root_unavailable'
  kind?: 'fixed' | 'removable' | 'network' | 'optical' | 'ramdisk' | 'unknown' | 'filesystem' | 'mount' | 'directory' | 'cloud-directory'
}

export interface DirectoryBreadcrumb { name: string; token: string }

export interface DirectoryListing {
  platform: string
  location: string
  current_token: string
  current_selection_token: string
  parent_token?: string
  next_page_token?: string
  breadcrumbs: DirectoryBreadcrumb[]
  items: DirectoryItem[]
  truncated: boolean
}

export type MediaType = 'movie' | 'tv'
export interface RuleSetCondition<T> { include: T[]; exclude: T[] }
export interface ClassificationConditions {
  genre_ids: RuleSetCondition<number>
  original_languages: RuleSetCondition<string>
  production_countries?: RuleSetCondition<string>
  origin_countries?: RuleSetCondition<string>
  release_year: { from?: number; to?: number } | null
}
export interface ClassificationCategory { id: string; name: string; conditions: ClassificationConditions }
export interface ClassificationGroup { media_type: MediaType; categories: ClassificationCategory[]; fallback_category_name: string }
export interface ClassificationRulesV1 { version: 1; groups: ClassificationGroup[] }
export type RecognitionRuleMediaType = 'all' | 'movie' | 'tv'
export interface RecognitionRule { enabled: boolean; media_type: RecognitionRuleMediaType; pattern: string; replacement: string }
export interface MediaClassificationProfileSummary {
  id: number; code: string | null; name: string; kind: 'system' | 'custom'; protected: boolean
  schema_version: 1; revision: number; movie_category_count: number; tv_category_count: number; builtin_recognition_pack_count: number; recognition_rule_count: number
  created_at: string; updated_at: string
}
export interface MediaClassificationProfileDetail extends MediaClassificationProfileSummary {
  rules: ClassificationRulesV1; builtin_recognition_packs: Array<'tv-v1' | 'anime-v1'>; recognition_rules: RecognitionRule[]
  movie_directory_template: string; movie_filename_template: string
  tv_directory_template: string; tv_filename_template: string
}

export type MediaLibraryStatus = 'disabled' | 'initializing' | 'attaching_listener' | 'catch_up_reconciliation' | 'listening' | 'initialization_failed'
export interface ProviderSynchronization {
  pending_publications?: number; path_repairs?: number; pending_confirmations?: number
  error_code?: string; next_retry_at?: string | null
  mode: string; last_complete_at: string | null; pending_directories: number; missing_candidates: number
  cooldown_until: string | null; estimated_coverage_at: string | null; estimate_is_lower_bound: boolean
  oldest_pending_at: string | null; delayed: boolean
}
export interface MediaLibraryDetail {
  synchronization?: ProviderSynchronization
  ready?: boolean; readiness_status?: 'ready' | 'disabled' | 'unavailable' | 'credentials_required' | 'repairing' | 'repair_failed' | 'busy' | 'initializing' | 'checking'
	retirement?: { status: 'deleting'; job_id: string; error_code?: string }
  id: number; name: string; storage_id: number; storage_name: string; profile_id: number; profile_name: string
  connection_id?: number; auto_listen_default: boolean
  profile_revision: number; relative_root: string; enabled: boolean; recursive: boolean
  full_scan_interval_hours: number; incremental_minutes: number; video_extensions: string[]; ignore_patterns: string[]
	strm_asset_default_extensions: string[]; strm_asset_extra_extensions: string[]; strm_asset_effective_extensions: string[]
  metadata_language: string; metadata_region: string; match_strategy: string
  provider_rate_per_second: number; provider_concurrency: number; metadata_rate_per_second: number; metadata_concurrency: number
  strm_enabled: boolean; strm_local_path: string; signed_proxy_enabled: boolean
  metadata_artifacts_enabled: boolean; upload_sidecars: boolean; cloud_empty_cleanup_enabled?: boolean
  artifact_generation: number; artifact_applied_generation: number; artifact_status: string; artifact_error: string; artifact_updated_at: string | null
  status: MediaLibraryStatus; status_error_code: string; next_retry_at: string | null
  last_scan_at: string | null; last_successful_scan_at: string | null; baseline_generation: number; dirty_generation: number
  reclassification_due: boolean; entry_count: number; created_at: string; updated_at: string
  structure_status: 'pending' | 'queued' | 'running' | 'healthy' | 'issues' | 'repairing' | 'failed'; structure_issue_count: number; structure_error_code: string; structure_checked_at: string | null
  sort_order: number; transfer_mode: 'move' | 'copy' | 'symlink'; conflict_policy: 'ask' | 'overwrite' | 'skip' | 'rename'
  movie_directory_template: string; movie_filename_template: string
  tv_directory_template: string; tv_filename_template: string
}
export interface MediaLibraryScanRun {
  id: number; library_id: number; kind: 'initial' | 'catch_up' | 'event' | 'incremental' | 'full' | 'manual' | string
  status: 'running' | 'catalog_ready' | 'success' | 'superseded' | 'failed'; phase: string; generation: number; discovered: number; added: number; updated: number; removed: number
  matched: number; unrecognized: number; cache_hits: number; recognition_failed: number
  enumerated: number; processed: number; persisted: number; deduplicated: number; recognition_total: number; recognition_completed: number
  persistence_stage: string; database_error_class: string; catalog_published_at: string | null
  error_code: string; partial: boolean; started_at: string; finished_at: string | null
}
export interface MediaLibraryDeletionResult { deleted: boolean; status?: 'deleting'; job_id?: string }
export interface MediaLibraryEntry {
  id: number; library_id: number; relative_path: string; size: number; modified_at: string
  media_type: 'movie' | 'tv' | 'unknown'; title: string; series_title: string; season: number | null; episode: number | null
  match_status: string; tmdb_id?: number; release_year?: number; match_confidence?: number; recognition_error_code: string
  category_name: string; matched_rule_id: string | null; last_generation: number
  created_at: string; updated_at: string
}
export interface MediaCatalogItem {
  id: string; title: string; kind: 'movie' | 'series'; file_count: number; season_count: number; episode_count: number
  size: number; modified_at: string; category_name: string; match_status: string; tmdb_id?: number; release_year?: number; confidence?: number; recognition_error_code?: string
  original_title?: string; overview?: string; poster_url?: string; backdrop_url?: string
  recognition_token?: string; recognition_revision?: number; manual_override: boolean
  library_works: MediaCatalogLibraryWork[]
}
export interface MediaCatalogLibraryWork { library_id: number; library_name: string; work_id: string; file_count: number }
export interface MediaCatalogEpisode {
  id: number; title: string; season: number | null; episode: number | null; relative_path: string; size: number; modified_at: string
}
export interface MediaCatalogSeason { number: number; episodes: MediaCatalogEpisode[] }
export interface MediaCatalogManagedTransfer { transfer_task_id: string; download_task_id: string; identity_revision: number; file_count: number }
export interface MediaCatalogDetail { work: MediaCatalogItem; seasons: MediaCatalogSeason[]; files: MediaCatalogEpisode[]; reorganizable_transfers: MediaCatalogManagedTransfer[] }
export interface MediaCatalogPage extends PageResponse<MediaCatalogItem> { categories: string[] }
export interface MediaCatalogDeletionPreview {
  deletion_id: string
  library_id: number; library_name: string; storage_type: string; title: string; file_count: number; total_bytes: number
  relative_paths: string[]; strm_impact_count: number; missing_count: number; warnings: string[]; confirmation_token: string; expires_at: string
}
export interface MediaCatalogDeletionResult { deleted: boolean; removed_files: number; missing_files: number }
export interface MediaCatalogDeletionProgress {
  deletion_id?: string; phase: 'preparing' | 'ready' | 'deleting' | 'committing' | 'completed' | 'interrupted'; title: string
  processed_files: number; total_files: number; removed_files: number; missing_files: number
}
export interface MediaLibraryStructureIssue { code: string; kind: 'video' | 'sidecar'; title?: string; current_path?: string; expected_path?: string; conflict_sources?: string[]; conflict_source_count?: number; repairable: boolean }
export interface MediaLibraryStructureIssueMember { token: string; source_path: string; recommended: boolean }
export interface MediaLibraryStructureIssueSummary {
  token: string; code: string; kind: 'video' | 'sidecar'; state: 'needs_attention' | 'pending_repair' | 'unrecognized' | 'manual_identity_resolved' | string
  repairable: boolean; title?: string; current_path?: string; expected_path?: string; recognition_token?: string
  media_type?: 'movie' | 'tv'; release_year?: number; tmdb_id?: number; poster_path?: string
  conflict_source_count?: number; affected_file_count?: number; recommended_member_token?: string; members: MediaLibraryStructureIssueMember[]
  review_action?: MediaLibraryStructureSelectionAction | 'manual_recognition'; review_member_token?: string; review_state?: 'draft' | 'submitted'
}
export interface MediaLibraryStructureReviewSummary { diagnosis_revision: string; review_revision: number; pending_total: number; handled_total: number; pending_repairable_count: number; pending_classifications: MediaLibraryStructureClassifications; handled_classifications: MediaLibraryStructureClassifications }
export interface MediaLibraryStructureIssuePage extends PageResponse<MediaLibraryStructureIssueSummary>, MediaLibraryStructureReviewSummary {}
export type MediaLibraryStructureIssueMemberPage = PageResponse<MediaLibraryStructureIssueMember>
export type MediaLibraryStructureSelectionAction = 'repair' | 'keep_recommended' | 'keep_member' | 'keep_all_versions' | 'skip'
export interface MediaLibraryStructureSelection { issue_token: string; action: MediaLibraryStructureSelectionAction; member_token?: string }
export interface MediaLibraryStructureBulkSelection { codes: string[]; action: 'keep_recommended' | 'skip' }
export interface MediaLibraryStructureSelectionPreview {
  library_id: number; revision: string; issue_count: number; recycle_count: number; move_count: number; skipped_count: number
  selections?: MediaLibraryStructureSelection[]; confirmation_token: string; expires_at: string
  items?: MediaLibraryStructurePreviewItemPage
}
export interface MediaLibraryStructurePreviewItem { action: 'keep' | 'move' | 'recycle'; kind: 'video' | 'sidecar'; current_path: string; expected_path: string }
export type MediaLibraryStructurePreviewItemPage = PageResponse<MediaLibraryStructurePreviewItem>
export interface MediaLibraryStructureClassifications { unrecognized: number; missing_season_episode: number; naming_mismatch: number; location_mismatch: number; invalid_path: number; template_unavailable: number; duplicate_target: number; recognition_suspect_conflict: number; catalog_duplicate_conflict: number; sidecar_target_conflict: number }
export interface MediaLibraryStructureDiagnostics { library_id: number; job_id?: string; scan_run_id?: number; generation: number; scan_kind: string; status: MediaLibraryDetail['structure_status']; total_items: number; processed_items: number; issue_count: number; repairable_count: number; unrecognized: number; classifications: MediaLibraryStructureClassifications; error_code: string; started_at?: string; checked_at?: string; issues: MediaLibraryStructureIssue[]; revision: string }
export interface MediaLibraryStructurePreview { library_id: number; revision: string; issue_count: number; repairable_count: number; move_count: number; issues: MediaLibraryStructureIssue[]; confirmation_token: string; expires_at: string }
export interface MediaLibraryStructureRepair { id: string; job_id?: string; library_id: number; scope: 'full' | 'work'; generation: number; phase: 'queued' | 'executing' | 'reconciling' | 'completed' | 'partial_failed' | 'failed'; issue_count: number; total_items: number; processed_items: number; succeeded_items: number; failed_items: number; blocked_items: number; last_error_code: string; created_at: string; updated_at: string; finished_at?: string }
export interface MediaLibraryStructureRepairItem { ordinal: number; action: 'move' | 'recycle'; kind: string; source_path: string; target_path?: string; status: 'failed' | 'blocked'; attempt_count: number; error_code: string; error_message: string; updated_at: string }
export interface TMDBGenre { id: number; name: string }
export interface TMDBCompany { tmdb_id: number; name: string }
export interface TMDBPerson { tmdb_id: number; name: string; character?: string; job?: string; profile_path?: string }
export interface MediaMetadataEditable {
  title: string; original_title: string; release_date: string; overview: string; tagline: string; status: string
  vote_average: number; vote_count: number; runtime_minutes: number; season_count: number; episode_count: number
  genres: TMDBGenre[]; production_countries: string[]; origin_countries: string[]; original_language: string; spoken_languages: string[]
  studios: TMDBCompany[]; directors: TMDBPerson[]; writers: TMDBPerson[]; cast: TMDBPerson[]; poster_path: string; backdrop_path: string
}
export interface MediaMetadataImageOption { path: string; url: string }
export interface MediaMetadataDocument { library_id: number; work_id: string; revision: number; tmdb_id: number; media_type: 'movie' | 'tv'; manual_override: boolean; editable: MediaMetadataEditable; poster_options: MediaMetadataImageOption[]; backdrop_options: MediaMetadataImageOption[] }
export interface MediaRecognitionSummary {
  token: string; status: 'matched' | 'unrecognized'; error_code: string; title: string; media_type: 'movie' | 'tv' | ''
  release_year?: number; tmdb_id?: number; confidence?: number; category_name: string; manual_override: boolean
  file_count: number; source_summary: string; source_directory: string; updated_at: string
}
export interface TMDBCandidate {
  id: number; title: string; original_title?: string; media_type: 'movie' | 'tv'; original_language: string; release_year?: number; confidence: number
}
export interface PageResponse<T> extends ListResponse<T> { page: number; page_size: number }
export interface MediaLibraryWritePayload {
  name: string; storage_id: number; profile_id: number; relative_root_token?: string; relative_root?: string
  enabled: boolean; recursive: boolean; full_scan_interval_hours: number; incremental_minutes: number
  video_extensions: string[]; strm_asset_extra_extensions: string[]; ignore_patterns: string[]; metadata_language: string; metadata_region: string; match_strategy: string
  provider_rate_per_second: number; provider_concurrency: number; metadata_rate_per_second: number; metadata_concurrency: number
  strm_enabled: boolean; strm_local_root_token?: string; metadata_artifacts_enabled: boolean; upload_sidecars: boolean; cloud_empty_cleanup_enabled?: boolean
  transfer_mode: 'move' | 'copy' | 'symlink'; conflict_policy: 'ask' | 'overwrite' | 'skip' | 'rename'
  movie_directory_template: string; movie_filename_template: string
  tv_directory_template: string; tv_filename_template: string
}

export interface RuntimeLogEntry {
  timestamp: string; level: 'debug' | 'info' | 'warn' | 'error'; message: string; module: string; component: string
  operation?: string; operation_label?: string; plugin_id?: string; fields: Record<string, unknown>
  event_id?: string; stage?: string; outcome?: string
}
export interface RuntimeLogResult { list: RuntimeLogEntry[]; next_cursor?: string; snapshot_to?: string; scanned_bytes: number; malformed: number; partial: boolean }
export interface RuntimeLogFacets { levels: string[]; modules: string[]; components: string[]; operations: string[]; plugin_ids: string[] }
export interface RuntimeLogPolicy { level: 'debug' | 'info' | 'warn' | 'error'; max_file_mib: number; max_backups: number; retention_days: number; max_total_mib: number }
export interface RuntimeLogSettings extends RuntimeLogPolicy { revision: number; health: { degraded: boolean; reason?: string } }

export interface DownloaderCapabilities {
  pause: boolean; resume: boolean; cancel: boolean; delete_data: boolean
  download_speed: boolean; upload_speed: boolean; eta: boolean; seeding: boolean; native_offline: boolean
  output_constraint: 'none' | 'local_staging' | 'provider_storage'
  share_receive: boolean
}
export interface DownloaderOption {
  id: string; name: string; type: 'fake' | 'qbittorrent' | 'pan115_offline' | 'quark_share'
  capabilities: DownloaderCapabilities
  execution_location: 'server' | 'node'
}
export interface DownloaderSummary {
  max_concurrent_downloads?: number
  id: string; name: string; type: 'fake' | 'qbittorrent' | 'pan115_offline' | 'quark_share'; base_url: string; enabled: boolean
  sort_order: number
  execution_location: 'server' | 'node'; node_id?: string; node_name?: string
  downloader_save_root?: string; node_mount_root?: string
  storage_id: number | null; storage_name: string; provider_directory_path: string
  auto_listen_life_events: boolean
  life_event_default_library_id?: number; life_event_default_library_name: string
  username_configured: boolean; password_configured: boolean; capabilities: DownloaderCapabilities
  health: { status: 'unknown' | 'online' | 'offline'; version: string; error_code: string; last_checked_at: string | null }
  created_at: string; updated_at: string
}
export interface TransferNodeCapabilities {
  codes: string[]; max_concurrent: number; managed_free_bytes?: number; managed_free_bytes_known: boolean
}
export interface TransferNodeSummary {
  id: string; name: string; api_url: string
  status: 'pending' | 'online' | 'offline' | 'disabled' | 'revoked'
  platform: 'linux' | 'windows'; architecture: 'amd64' | 'arm64'
  protocol_min: number; protocol_max: number; agent_version: string
  capabilities: TransferNodeCapabilities; free_bytes?: number; free_bytes_known: boolean
  last_error_code?: string; last_heartbeat_at?: string; revision: number; default: boolean
  created_at: string; updated_at: string
}
export interface TransferNodeSettings { default_node_id?: string; revision: number }
export interface TransferNodeInstallation {
  available: boolean
  shell?: 'bash' | 'powershell'
  command?: string
  version?: string
  docker_hub_namespace?: string
}
export interface CreateTransferNodeResult { node: TransferNodeSummary; enrollment_token: string; expires_in_seconds: number; installation: TransferNodeInstallation }
export interface DownloadSettings {
  configured: boolean; absolute_path: string; revision: number; updated_at: string
}
export interface MetadataSettings {
  tmdb_configured: boolean; custom_configured: boolean; credential_source: 'custom' | 'deployment' | 'builtin' | 'none'
  credential_kind: 'read_access_token' | 'api_key' | ''
  api_base_url: string; image_base_url: string; revision: number; updated_at: string
}
export interface AIRecognitionSettings {
  enabled: boolean; provider_type: 'openai_compatible' | 'google_ai_studio'; base_url: string
  api_key_configured: boolean; model: string; send_relative_basenames: boolean
  revision: number; updated_at: string
}
export interface AIProviderModel { id: string; display_name: string }
export interface DownloadTaskSummary {
  acquisition_state?: 'waiting_capacity' | 'active' | 'observing' | 'reconnecting' | 'cloud_ready' | 'cancelled_stop_pending' | 'clock_unknown'
  offline_started_at?: string; offline_deadline_at?: string; offline_ready_at?: string
  offline_start_provenance?: 'dispatch' | 'accepted' | 'provider_added'
  wait_reason?: { code: string; message: string }
  control_pending?: boolean
  id: string; job_id: string; owner_id: number; downloader_id: string | null; downloader_name: string; provider_type: string
  display_name: string; job_status: string; provider_status: string; phase: string; progress: number | null
  bytes_completed: number | null; bytes_total: number | null; download_speed: number | null; upload_speed: number | null
  eta_seconds: number | null; last_sampled_at: string | null; last_error_code: string; last_error_message: string
  created_at: string; updated_at: string; finished_at: string | null
	profile_id: number; profile_revision: number; scrape_status: string; scrape_title: string; scrape_media_type: string
	scrape_category: string; scrape_tmdb_id: number | null; scrape_confidence: number | null
	scrape_season: number | null; scrape_episode: number | null; manifest_file_count: number
  identity_source: 'manual' | 'direct_id' | 'automatic' | 'ai' | 'local_provisional' | ''
  identity_status: 'verified' | 'provisional' | 'local_provisional' | ''; identity_locked: boolean; identity_revision: number
  target_library_id: number | null; target_library_name: string; route_kind: string; transfer_mode: string; conflict_policy: string; transfer_phase: string
  transfer_task_id: string; transfer_job_id: string; transfer_job_status: string
  can_retry_import?: boolean; retry_import_hint?: string
  seeding_task_id: string; seeding_job_id: string; seeding_job_status: string; seeding_phase: string
  lifecycle_scope: 'active' | 'history'
  execution_location: 'server' | 'node'; node_id?: string; node_name?: string
}

export interface SeedingSettings {
  enabled: boolean; minimum_seed_minutes: number; minimum_ratio: number
  completion_mode: 'all' | 'any'; revision: number; updated_at: string
}
export interface SeedingTaskSummary {
  id: string; job_id: string; job_status: string; download_task_id: string; owner_id: number
  downloader_name: string; display_name: string; provider_type: string; transfer_mode: 'move' | 'copy' | 'symlink'; delete_data: boolean
  purpose?: 'source_cleanup' | 'seeding'
  cleanup_enabled: boolean; minimum_seed_minutes: number; minimum_ratio: number; completion_mode: 'all' | 'any'
  phase: 'queued' | 'seeding' | 'cleanup' | 'retained' | 'completed' | 'failed'
  ratio: number | null; seeded_seconds: number | null; uploaded_bytes: number | null; last_sampled_at: string | null
  last_error_code: string; created_at: string; updated_at: string; finished_at: string | null
}

export type ServerUpdateChannel = 'beta' | 'stable'
export type ServerUpdatePhase =
  | 'idle'
  | 'checking'
  | 'available'
  | 'downloading'
  | 'ready'
  | 'waiting_for_exit'
  | 'replacing'
  | 'restarting'
  | 'verifying'
  | 'succeeded'
  | 'failed'
  | 'rolled_back'

/** Public-safe projection returned by the Server update API. */
export interface ServerUpdateStatus {
  current_version: string
  current_commit: string
  official_build: boolean
  comparable: boolean
  channel: ServerUpdateChannel
  revision: number
  latest_version?: string
  update_available: boolean
  install_enabled: boolean
  deployment_managed: boolean
  managed_reason?: string
  phase: ServerUpdatePhase
  target_version?: string
  error_code?: string
  last_checked_at?: string
}
