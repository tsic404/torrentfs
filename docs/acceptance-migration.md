# 验收载体到单测的迁移映射

设计锚点：`tsic/torrentfs-design@1214ce62faaad1b26e0b46136a7dc68fde395a55`
（`docs/verification/function-points.md` 的隔离/运行分列）。实现仓：
`tsic404/torrentfs`，本文件与新增单测位于分支 `multica/TSI-5139`。

本文件记录 **本轮** 的迁移映射与覆盖率口径。按「先测后删」，替代单测先通过、
映射由代码评审确认后才清理旧载体；本 PR 不删除 `tests/acceptance/`。

## 1. 载体盘点

`tests/acceptance/` 共 134 个文件，TC 并集 73 个（64 个 shell ID，其中 49 个
另有 Rust 载体，15 个仅 shell、9 个仅 Rust）：

| 类别 | 数量 | 说明 |
|---|---:|---|
| `tc_*.sh` | 64 | 旧验收 shell 载体（FUSE / swarm / 容器 / 时序） |
| `test_tc_*.rs` | 58 | 旧验收 Rust 载体，125 个 `#[test]`，在独立 `acceptance` test target 内 |
| `lib_*.sh` / `lib_*.pl` | 7 | 旧载体共享件（fixture、FUSE harness、swarm、目录遍历） |
| 共享 `.rs` | 5 | `common.rs`、`main.rs`（注册表/runner）、`seed_peer.rs`、`stats_support.rs`、`wire_peer.rs` |

9 个 ID 只有 Rust 载体、没有 shell：`tc_cache_06..11`、`tc_config_08`、
`tc_config_09`、`tc_seeding_04`；对应的 `tests/acceptance/test_tc_*.rs`
模块存在并已注册到 `tests/acceptance/main.rs`，其中 `test_tc_seeding_04.rs`
未标 `ignore`，被 `cargo test --workspace` 选中。

CI 入口与「选中 / 跳过 / 实跑」：

| 入口 | 覆盖载体 | 选中 | 跳过 | 实跑 |
|---|---|---|---|---|
| `entrypoint-test` | 64 个 `tc_*.sh`、`lib_*` | `bash -n` / `perl -c` 语法选择 | — | 只语法检查，不执行 |
| `ci/tests/entrypoint_test.sh` | 容器参数/配置优先级 shell 断言 | `apply_config_override` 等 | — | 实跑（本提交 Entrypoint Shell Tests 通过） |
| `docker-build-amd64`（仅 amd64 job） | `tc_container_01..08`、`tc_recovery_03.sh` | 容器用例循环 | 环境无能力时脚本自退 2（记 SKIP） | 能力具备时实跑；`docker-build-arm64` 只构建镜像，不跑该循环 |
| `acceptance-fuse-e2e` | 16 个 shell + `tc_negative_03`、`tc_recovery_0*` Rust | 显式清单 | 无 `/dev/fuse` 时脚本退 2 / Rust 自跳过 | 有设备时实跑 |
| `test`（`cargo test --workspace`） | 58 个 Rust 载体 | `acceptance` target 被构建并选中 | 依赖 `/dev/fuse` 的模块在无设备环境自跳过 | 不依赖设备的模块实跑 |

其他调用面：

- `ci/tests/session_recovery_e2e.sh`：`source tests/acceptance/lib_fuse_harness.sh`。
- `tests/acceptance/main.rs`：TC id 注册表与注册表自检；每个 `test_tc_*.rs`
  声明 `pub const TC_ID`。
- `tests/e2e_test.rs`、`tests/fuse_publish_failure_recovery_test.rs` 只在注释中
  引用旧模块，无编译期依赖。
- `README.md` 提到 `cargo test --test acceptance` 入口。

## 2. 分流规则

- **隔离判据**：小型固定种子、临时目录、受控回包/时钟，直接断言值、errno、
  副作用。迁入 `src/**` 的 `#[cfg(test)]` 单元测试（`cargo test --lib --bins`
  执行），函数名 `<场景>__<可观察结果>`，不含 TC/AC 编号。
- **运行判据**：真实 FUSE 挂载、真实 peer/swarm、容器、信号/重启、墙钟时序。
  保留独立验证，不以改名后的脚本或集成测试冒充单测。
- 一个 TC 可同时含两类判据：隔离部分给单测，运行部分留在旧载体/独立验证。

## 3. 映射表

缩写：`fs` = `src/fuse/fs_service.rs`，`st` = `src/fuse/stats.rs`，
`db` = `src/infrastructure/db/tests.rs`，`cfg` = `src/infrastructure/config/mod.rs`，
`cache` = `src/infrastructure/cache/mod.rs`，`eng` = `src/infrastructure/download/engine.rs`，
`ps` = `src/infrastructure/download/piece_store.rs`，
`sched` = `src/infrastructure/download/piece_scheduler.rs`，
`meta` = `src/infrastructure/metadata/mod.rs`，`main` = `src/main.rs`。
“运行载体”列出现存载体；未在本 CI 执行的保留为独立验证，清理时按第 6 节保留。

| 旧项 | AC | 功能点 | 隔离判据的替代单测（文件::测试名） | 运行载体 |
|---|---|---|---|---|
| TC-ingest-01 | AC-01 | C-3.1 | `fs::persisted_projection__carries_declared_mode_and_size` | `tc_ingest_01.sh`（acceptance-fuse-e2e） |
| TC-ingest-02 | AC-02 | C-3.1 | `src/fuse/lookup.rs::pending_index_projects_multifile_tree` | `tc_ingest_02.sh`（acceptance-fuse-e2e） |
| TC-ingest-03 | AC-03 | C-3.3 | `db::rename_metadata_directory__renames_descendants_and_repoints_source_paths`、`fs::rename_dir_invalidates_the_old_projection_entry`、`fs::unlink_hides_name_from_readdir_while_open` | `tc_ingest_03.sh`（acceptance-fuse-e2e） |
| TC-ingest-04 | AC-04 | C-3.3 | `db::rename_torrent_across_directories__moves_the_source_path`、`fs::cross_directory_mv_evicts_stale_torrent_root_cache`、`fs::rename_missing_destination_parent_returns_not_found` | `tc_ingest_04.sh`（未入 CI，保留） |
| TC-ingest-05 | AC-05 | C-3.2 | `db::test_identical_bytes_share_content_across_source_paths`、`db::same_info_hash_across_source_paths__keeps_separate_rows`、`db::test_overwrite_keeps_shared_info_hash_state` | `tc_ingest_05.sh`（保留） |
| TC-ingest-06 | AC-06 | C-2.4 | `fs::flush_empty_torrent_returns_einval`、`fs::flush_invalid_torrent_returns_corrupt_torrent`、`fs::release_empty_torrent_is_fast_path`、`fs::release_invalid_torrent_is_fast_path`、`fs::release_moves_the_buffer_and_flush_shares_it`、`fs::release_rejection_invalidates_the_metadata_entry`、`fs::rejected_retry_is_judged_by_content_without_the_notification`、`fs::late_rejection_keeps_the_rewrite_bytes_it_cannot_judge`、`fs::late_close_does_not_deliver_a_complete_rewrite`、`fs::writer_close_with_a_reader_open_still_delivers`、`fs::zero_length_and_failed_writes_do_not_take_the_round`、`fs::non_owner_flush_does_not_validate`、`fs::non_truncating_overwrite_delivers_from_the_writing_handle`、`fs::truncating_reopen_replaces_the_write_round`、`fs::unlink_ends_the_active_write_round`、`fs::removed_name_cannot_take_a_new_round`、`fs::replaced_name_keeps_the_old_inode_for_its_reader`、`fs::zero_length_write_past_eof_keeps_the_buffer`、`fs::rejection_keeps_the_inode_until_the_last_reference`、`fs::hidden_rebuild_yields_the_name_to_a_later_create`、`fs::truncating_open_alone_does_not_revive_a_rejected_torrent`、`fs::valid_flush_then_path_truncate_to_zero_settles_empty`、`fs::valid_flush_then_trailing_zero_byte_delivers_the_extended_payload`、`fs::same_inode_retry_registers_only_from_the_retry_close`、`fs::closing_one_read_handle_keeps_a_delivered_seed_visible`、`fs::truncating_open_keeps_the_namespace_verdicts`、`fs::truncating_open_empties_a_live_metadata_torrent`、`fs::rejected_metadata_survives_a_burst_of_rejections`、`fs::plain_open_does_not_rebuild_a_rejected_name`、`fs::release_invalid_overwrite_removes_existing_db_row`、`fs::release_empty_overwrite_removes_existing_db_row`、`meta::test_invalid_torrent_returns_error` | `torrent_rejection_retry.sh`（acceptance-fuse-e2e；设计 TC-ingest-06，见 `tests/acceptance/main.rs` 的 `NAMED_CARRIER_SCRIPTS`） |
| TC-ingest-07 | AC-07 | C-3.3 / C-9.1 | `db::file_backed_database__reopen_keeps_the_torrent` | `tc_ingest_07.sh`（保留） |
| TC-ingest-08 | AC-08 | C-3.1 | `db::inserted_files__record_the_full_relative_path`、`db::nested_file_path__is_stored_as_one_file_entry`、`meta::test_multifile_utf8_nonascii_names` | `tc_ingest_08.sh`（保留） |
| TC-read-01 | AC-10 | C-4.1 | `fs::read_hits_l1_without_the_state_database` | `tc_read_01.sh`（acceptance-fuse-e2e） |
| TC-read-11 | AC-10 | C-4.1 / C-3.4 | `meta::test_piece_size_matches_piece_length_and_last_remainder` | `tc_read_11.sh`（保留） |
| TC-read-02 | AC-11 | C-4.1 | `fs::data_read__returns_exact_bytes_for_head_middle_and_clipped_tail`（新增） | `tc_read_02.sh`（保留） |
| TC-read-03 | AC-12 | C-4.1 | `fs::read_at_or_past_eof_returns_empty`、`fs::zero_length_read_returns_empty` | `tc_read_03.sh`（保留） |
| TC-read-04 | AC-13 | C-3.1 | `fs::persisted_projection__carries_declared_mode_and_size` | `tc_read_04.sh`（acceptance-fuse-e2e） |
| TC-read-06 | AC-14 | C-4.5 | `src/fuse/mod.rs::pending_tests::coalesces_same_range_into_one_group_and_fans_out_data`、`src/fuse/mod.rs::pending_tests::late_joiner_keeps_own_deadline` | `tc_read_06.sh`（保留） |
| TC-read-07 | AC-15 | C-4.5 | `src/fuse/mod.rs::pending_tests::reinsert_same_range_after_resolve_creates_new_group`、`src/fuse/worker_pool.rs::concurrency_is_bounded_by_worker_count` | `tc_read_07.sh`（保留） |
| TC-read-08 | AC-16 | C-4.5 | `src/fuse/worker_pool.rs::queue_is_bounded_with_backpressure`、`src/fuse/worker_pool.rs::submit_blocks_when_queue_full_and_resumes`、`src/fuse/mod.rs::pending_tests::insert_blocks_when_full_and_resumes_after_slot_frees` | `tc_read_08.sh`（保留） |
| TC-read-05 | AC-17 | C-4.4 | `eng::read_stall_cause_separates_cache_from_swarm`、`eng::cache_stall_message_names_cache_cause_and_swarm_state`、`eng::no_seeder_hint_reports_live_counts` | `tc_read_05.sh`（保留） |
| TC-read-09 | AC-18 | C-4.3 | `eng::sourceless_verdict_reannounces_once_per_half_window`、`eng::sourceless_verdict_lapses_one_window_after_the_probe`、`eng::cold_flight_reannounces_once_per_quarter_of_the_window` | `tc_read_09.sh`（保留） |
| TC-read-10 | AC-19 | C-4.3 | 同上三条 | `tc_read_10.sh`（保留）；行为命名模块 `empty_swarm_verdict_inheritance.rs`（见 `tests/acceptance/main.rs` 的 `NAMED_CARRIER_MODULES`） |
| TC-rofs-01 | AC-20 | C-2.2 | `fs::data_namespace_create_mknod_mkdir_return_erofs`、`fs::data_namespace_write_returns_erofs`、`fs::data_namespace_unlink_rmdir_return_erofs`、`fs::data_namespace_setattr_returns_erofs` | `tc_rofs_01.sh`（acceptance-fuse-e2e） |
| TC-rofs-02 | AC-21 | C-2.2 / C-3.3 | `fs::data_namespace_rename_returns_erofs`、`fs::data_namespace_rename__missing_source_still_returns_erofs`（新增） | `tc_rofs_02.sh`（保留） |
| TC-rofs-03 | AC-22 | C-2.2 | `fs::stats_write_returns_eperm`、`fs::stats_unlink_returns_eperm`、`fs::root_and_stats_setattr_return_eperm` | `tc_rofs_03.sh`（保留） |
| TC-stats-01 | AC-40 | C-6.1 | `st::test_global_stats_english_headers`、`st::test_global_stats_ascii_borders`、`st::test_global_stats_no_torrent_details` | `tc_stats_01.sh`（acceptance-fuse-e2e） |
| TC-stats-02 | AC-41 | C-6.1 / C-6.2 | `st::test_torrent_stats_english_status`、`st::test_torrent_stats_has_title_line` | `tc_stats_02.sh`（acceptance-fuse-e2e） |
| TC-stats-03 | AC-42 | C-6.1 | `st::directory_stats__includes_descendants_and_excludes_prefix_neighbours`（新增）、`st::test_directory_stats_summary_lists_each_torrent` | `tc_stats_03.sh`（保留） |
| TC-stats-04 | AC-43 | C-6.1 / C-6.5 | `st::test_summary_torrent_stats_prefers_piece_snapshot` | `tc_stats_04.sh`（保留） |
| TC-stats-05 | AC-44 | C-6.1 | `fs::stats__absent_from_nested_metadata_and_torrent_subdirectories`（新增） | `tc_stats_05.sh`（真实挂载观察，保留） |
| TC-stats-06 | AC-45 | C-6.3.1 | `st::piece_marker__maps_each_piece_state_to_its_token`、`st::test_piece_block_marker_line_is_contiguous_and_whitespace_free` | `tc_stats_06.sh`（acceptance-fuse-e2e） |
| TC-stats-07 | AC-46 | C-6.3.3 | `sched::forward_gradient_descends_to_edge_then_zero`、`sched::effective_window_reserves_one_piece`、`sched::forward_step_priorities_are_bounded_by_window` | `tc_stats_07.sh`（保留） |
| TC-stats-08 | AC-47 | C-6.2 | `st::test_trackers_block_lists_tier_and_url_in_announce_order`、`st::test_trackers_block_zero_trackers_points_at_dht_and_lsd`、`st::test_trackers_block_unread_list_claims_no_cause` | `tc_stats_08.sh`（保留） |
| TC-seeding-01 | AC-50 | C-7.6 | — | `tc_seeding_01.sh`（保留，真实对端） |
| TC-seeding-02 | AC-51 | C-7 | —（无隔离单测：`test_pt_isolation_public_torrent_merges_trackers` 与 `test_pt_isolation_private_torrent_skips_merge` 都创建真实 `Session`，已 `#[ignore]`；tracker 列表变化只是支持证据，不代表 AC-51 的对端计数/缓存收敛） | `tc_seeding_02.sh`（acceptance-fuse-e2e，运行列判据：对端计数与缓存收敛）；真实会话回归由 `Run real-session regressions (no coverage)` 具名执行 |
| TC-seeding-03 | AC-52 | C-6.4 | `st::test_health_alert_zero_peers_zero_seeds`、`st::test_health_alert_waiting_for_peers_with_parked_read`、`st::test_health_alert_download_complete_suppresses` | `tc_seeding_03.sh`（保留） |
| TC-seeding-04 | AC-53 | C-7.6 / C-5.5 | `ps::is_piece_complete_requires_registration_not_file_existence` | `test_tc_seeding_04.rs`（Rust 载体，被 `cargo test --workspace` 选中，保留） |
| TC-cache-01 | AC-30 | C-5.1 | `cache::fresh_cache__counts_a_new_piece_and_reports_it_present`、`cache::cache_over_budget__evicts_the_least_recently_used_piece` | `cache_reread_no_refetch.sh`（acceptance-fuse-e2e） |
| TC-cache-02 | AC-31 | C-5.3 | `cache::cache_metadata__survives_restart_and_reports_the_piece`、`cache::test_restart_and_recheck_keep_piece_hit_counts` | `tc_cache_02.sh`（acceptance-fuse-e2e） |
| TC-cache-03 | AC-32 | C-5.1 | `cache::cache_over_budget__evicts_the_least_recently_used_piece`、`cache::test_eviction_after_restart_uses_disk_state`、`cache::test_rebuilt_piece_record_starts_at_zero` | `tc_cache_03.sh`（acceptance-fuse-e2e） |
| TC-cache-04 | AC-33 | C-5.4 | `cache::test_remove_infohash_pieces_purges_dir_and_metadata`、`cache::test_drop_infohash_state_if_absent_drops_when_dir_absent` | `tc_cache_04.sh`（保留） |
| TC-cache-05 | AC-34 | C-4.4 | `eng::cache_stall_hint_reports_numbers_and_evidence`、`eng::cache_stall_message_names_cache_cause_and_swarm_state` | `tc_cache_05.sh`（保留） |
| TC-cache-06 | AC-35 | C-5.5.2 | `ps::is_piece_complete_requires_registration_not_file_existence` | `test_tc_cache_06.rs`（Rust 载体） |
| TC-cache-07 | AC-35 | C-5.5.2 / C-3.4 | `meta::test_piece_size_exact_multiple_uses_full_piece_length`、`meta::test_piece_size_matches_piece_length_and_last_remainder` | `test_tc_cache_07.rs`（Rust 载体） |
| TC-cache-08 | AC-36 | C-5.5.3 | `eng::tests::publish_failure__leaves_no_final_piece_or_marker`（私有测试 ABI 驱动生产 `write_block`/`finish_piece`，分别注入写入/同步/最终发布故障；每类断言完成报错、原缓存树无最终片与 `.incomplete`、失败记录进入生产读路径；不启会话） | `tests/acceptance/test_tc_cache_08.rs::tc_cache_08_*_failure_is_delivered_and_leaves_no_cache_record`（真实会话注入，保留运行列，见证真实库实际收到错误） |
| TC-cache-09 | AC-37 | C-5.5.4 | `eng::tests::failed_piece_read__serves_the_published_prefix_and_eio_on_the_failed_piece`（受控片读、不启会话：起点在失败片内为 `EIO`；起点在前方跨入返回连续已发布前缀，跨洞也在首个不可服务字节处截断；前缀为空时保持等待不返回 `EIO`；单次从 `piece_len-2` 请求 4 字节恒定返回第一片末两字节） | `tests/acceptance/test_tc_cache_09.rs::tc_cache_09_*`（真实会话注入，运行列）；判据见设计 `092dab68` 的 C-5.5.4 / AC-37 |
| TC-cache-10 | AC-38 | C-5.5.5 | `ps::has_stale_piece_true_after_purge` | `test_tc_cache_10.rs`（Rust 载体） |
| TC-cache-11 | AC-39 | C-5.5.6 | `ps::has_stale_piece_true_after_truncate` | `test_tc_cache_11.rs`（Rust 载体） |
| TC-config-01 | AC-60 | C-8.1 | `cfg::test_default_config_is_empty_json`、`cfg::read_timeout_config__resolves_default_and_configured_seconds`、`cfg::peer_wait_cap_config__resolves_cap_or_none` | `tc_config_01.sh`（保留） |
| TC-config-02 | AC-61 | C-8.1 | `cfg::to_settings_json__emits_configured_values`、`cfg::minimal_config__parses_configured_values_and_leaves_others_none` | `tc_config_02.sh`（保留） |
| TC-config-03 | AC-62 | C-8.1 | `cfg::test_config_from_file_invalid_toml`、`cfg::test_config_rejects_unknown_section`、`cfg::test_config_rejects_unknown_key_in_section`、`cfg::test_concurrency_keys_reject_values_above_their_ceilings`、`cfg::test_local_timeout_keys_reject_values_above_one_day`、`main::config_check_requires_config` | `tc_config_03.sh`（保留） |
| TC-config-04 | AC-63 | C-8.1 | `cfg::minimal_config__parses_configured_values_and_leaves_others_none`、`cfg::test_default_config_is_empty_json` | `tc_config_04.sh`（保留） |
| TC-config-05 | AC-64 | C-1.1.4 | `main::config_check_accepts_db_and_cache`、`main::config_check_requires_config`、`main::config_check_still_conflicts_with_mountpoint` | `tc_config_05.sh`（保留） |
| TC-config-06 | AC-65 | C-4.2 / C-8.2 | `cfg::no_seeder_read_timeout_config__resolves_default_and_configured_seconds`、`eng::no_seeder_piece_wait_caps_at_short_timeout`、`eng::seeder_piece_wait_uses_full_timeout` | `tc_config_06.sh`（保留） |
| TC-config-07 | AC-66 | C-4.2 | `eng::peer_discovery_window_is_capped_by_the_read_timeout`、`eng::discovery_window_advice_names_the_binding_knob`、`eng::no_seeder_wait_names_the_window_that_elapsed` | `tc_config_07.sh`（保留） |
| TC-config-08 | AC-67 | C-8.3.7 / C-5.5 | `ps::is_piece_complete_requires_registration_not_file_existence` | `test_tc_config_08.rs`（Rust 载体） |
| TC-config-09 | AC-68 | C-8.3.7 | `cfg::disable_hash_checks_true__is_forced_false_with_one_downgrade_notice`（新增） | `test_tc_config_09.rs`（Rust 载体） |
| TC-container-01 | AC-70 | C-10.5 | `ci/tests/entrypoint_test.sh`：`run_daemon drops to torrentfs via setpriv`（脱权 argv）、`wait_for_fuse_mount returns 0 …`、`propagates torrentfs exit code …`、`clean exit without mount as failure (rc 1)`、`polls the full 30s budget …`（就绪/早退/预算，shell 断言，不计 Rust 行覆盖）；`main::blocked_device_probe_*` 只覆盖退出码分类，不冒充身份切换 | `tc_container_01.sh`（docker-build-amd64 实际运行） |
| TC-container-02 | AC-71 | C-10.5 | `fs::data_namespace_write_returns_erofs` 等只读分支（宿主侧读写） | `tc_container_02.sh`（docker-build 实际运行） |
| TC-container-03 | AC-72 | C-10.11 | `db::file_backed_database__reopen_keeps_the_torrent`（状态位置复用） | `tc_container_03.sh`（docker-build 实际运行） |
| TC-container-04 | AC-73 | C-10.2 | `ci/tests/entrypoint_test.sh::apply_config_override`（CLI > env > 默认、空值不注入；shell 断言，不计入 Rust 行覆盖） | `tc_container_04.sh`（docker-build 实际运行） |
| TC-container-05 | AC-74 | C-9.1.2 | `main::mountpoint_lock_is_exclusive_and_released_on_drop` | `tc_container_05.sh`（docker-build 实际运行） |
| TC-container-06 | AC-75 | C-10.2 | `ci/tests/entrypoint_test.sh` 的优先级/空值断言（shell，不计入 Rust 行覆盖） | `tc_container_06.sh`（docker-build 实际运行） |
| TC-container-07 | AC-76 | C-10.10 | `main::mountinfo_line_detects_fuse_with_varying_optional_fields`、`main::unmount_with_retry_gives_up_after_max_attempts` | `tc_container_07.sh`（docker-build 实际运行） |
| TC-container-08 | AC-77 | C-10.1 | `main::log_level_arg_maps_to_tracing_level`、`main::parse_rust_log_*`（仅参数解析分流）；`ci/tests/entrypoint_test.sh`：`wait_for_fuse_mount keeps diagnostics on stderr, not stdout`（stdout/stderr 分流，shell 断言） | `tc_container_08.sh`（docker-build-amd64 实际运行；非 TTY 单流与冻结日志前缀留真实容器观察） |
| TC-recovery-01 | AC-80 | C-9.1 | `db::file_backed_database__reopen_keeps_the_torrent`、`db::test_reopen_after_lost_user_version_succeeds_and_keeps_data` | `tc_recovery_01.sh`（acceptance-fuse-e2e） |
| TC-recovery-02 | AC-81 | C-11.6 | `fs::readdir_pages_to_the_end_without_gaps_or_duplicates`、`src/fuse/lookup.rs::pending_lookup_cost_is_independent_of_file_count`、`db::test_name_lookup_is_indexed_not_a_directory_scan` | `tc_recovery_02.sh`（保留） |
| TC-recovery-03 | AC-82 | C-9.2 | `main::wait_bounded_returns_finished_when_thread_exits`、`main::unmount_with_retry_gives_up_after_max_attempts` | `tc_recovery_03.sh`（docker-build 实际运行） |
| TC-recovery-04 | AC-83 | C-1.1.5 | `main::log_level_arg_maps_to_tracing_level`、`main::log_level_rejects_unknown_value`、`main::parse_rust_log_recognizes_known_levels_case_insensitively` | `tc_recovery_04.sh`（保留） |
| TC-recovery-05 | AC-84 | C-9.3 | `main::severed_session_is_recoverable_only_while_the_mount_is_attached`、`main::mountinfo_line_detects_fuse_with_varying_optional_fields`、`main::should_attempt_direct_unmount_only_for_root` | `tc_recovery_05.sh`（acceptance-fuse-e2e） |
| TC-negative-01 | AC-90 | C-2.2 | 同 TC-rofs-01 的四条 `data_namespace_*` | `tc_negative_01.sh`（保留） |
| TC-negative-02 | AC-91 | C-11.6 | `fs::readdir_pages_to_the_end_without_gaps_or_duplicates` | `tc_negative_02.sh`（保留） |
| TC-negative-03 | AC-92 | C-1.1 | `main::mountpoint_lock_is_exclusive_and_released_on_drop`、`main::fuse_probe_maps_only_permission_denied_to_blocked`、`main::uncreatable_mountpoint_maps_to_the_generic_failure_status` | `tc_negative_03.sh` + `cargo test --test acceptance -- tc_negative_03`（acceptance-fuse-e2e） |
| TC-negative-04 | AC-93 | C-6.2 | `st::test_global_stats_english_headers`、`st::test_torrent_stats_english_status`、`st::test_observability_renders_layered_cache_hit_rate` | `tc_negative_04.sh`（保留） |
| TC-negative-05 | AC-91 | C-11.6 | `src/fuse/lookup.rs::pending_lookup_cost_is_independent_of_file_count`、`db::test_directory_name_lookup_is_indexed_not_a_directory_scan` | `tc_negative_05.sh`（保留） |
| TC-negative-06 | AC-91 | C-11.6 | `db::test_name_lookup_is_indexed_not_a_directory_scan` | `tc_negative_06.sh`（保留） |

本轮相对首版（`350c811`）新增/加强的隔离单测为第 3 节映射表中的
`src/**` 内联模块 `#[test]` 函数，另有 1 个集成载体
`tests/restart_projection_test.rs`（文件态数据库重开 + 真实 `FsService`
会话构造，不计入单测覆盖）。

- 隔离判据新增/加强：`mount_root__…`、`persisted_projection__…`、
  `data_namespace_rename__…`、`directory_stats__includes…`、
  `disable_hash_checks_true__…`、`repository_traits__…`、
  `stats__absent_from_nested…`、`data_read__…`、`publish_failure_registry__…`（补充）、
  `getattr__…`、`lookup__…`、`mknod__…`、`read_stats__…`。
- AC-36/AC-37 的隔离面已有单测：`publish_failure__leaves_no_final_piece_or_marker`
  （写入/同步/最终发布三类故障、原缓存树无最终片与 `.incomplete`）与
  `failed_piece_read__serves_the_published_prefix_and_eio_on_the_failed_piece`
  （失败片 `EIO`、跨片精确前缀）。私有测试 ABI 只在 `test-hooks` 特性下编译，
  不进常规构建。「跨过失败片的读返回短读还是 `EIO`」已由设计 `092dab68`
  （PR #41，2026-12-12）裁定：起点在失败片内为 `EIO`，起点在前方跨入返回
  连续已发布前缀（跨洞在首个不可服务字节处截断），前缀为空按 C-4.2 等待；
  结果不因失败记录被先前读消费而改变。该判据的隔离单测即上述
  `failed_piece_read__…`；真实 libtorrent 收到错误仍留运行列。
- 纯转换/定位/DB/解析类：`src/fuse/lookup.rs`、`src/fuse/inodes.rs`、
  `src/fuse/stats.rs`、`src/infrastructure/config/enums.rs`、
  `src/infrastructure/config/rate_limits.rs`、`src/infrastructure/db/tests.rs`
  的新增函数。
- 删除的非隔离构造器用例：`new_with_db_and_cache__wires…`、
  `new_with_cache_path__creates…`、`to_fuse_attr__…`（会创建真实 libtorrent
  会话或 `TorrentFs` 后台线程）；投影重建移入集成载体
  `tests/restart_projection_test.rs::reopened_database__restores_the_metadata_projection`。

## 4. 不依赖专属 TC 的功能点

这些功能点在 `function-points.md` 中没有专属 TC 行，必须单独登记，避免只从
TC 列自动推导。

| 功能点 | 隔离判据的单测 | 适用的运行观察 |
|---|---|---|
| C-2.1 挂载根命名空间 | `fs::mount_root__lists_metadata_data_and_stats_only`、`fs::getattr__classifies_each_namespace_and_rejects_unknown_inodes`、`fs::lookup__resolves_namespaces_and_their_own_stats_only` | 真实挂载点的根列表与属性（FUSE 运行验收保留） |
| C-2.3 读错误翻译 | `src/fuse/errno.rs::download_failed_still_maps_to_eio`、`no_peers_maps_to_enodata_not_eio`、`download_timeout_maps_to_enodata_not_eio`、`no_seeder_timeout_maps_to_enodata`、`piece_not_ready_still_maps_to_eio`、`not_found_maps_to_enoent_not_enotdir`、`every_error_maps_to_its_contract_errno` | 真实 FUSE 直读下的超时/发布故障区分（保留） |
| C-2.5 在途投递与打开句柄 | `fs::pending_persist_uses_parked_bytes_for_name_listing_and_lookup`、`fs::unlink_while_open_keeps_handle_until_last_release`、`fs::release_timeout_keeps_new_bytes_and_previous_row`、`fs::release_overwrite_evicts_the_old_projection_inodes`、`fs::intra_directory_rename_waits_for_pending_add` | 内核目录项失效与已打开句柄的真实观察（保留） |
| C-5.2 缓存元数据落盘 | `cache::metadata_save_is_atomic_and_leaves_no_scratch`、`cache::test_flush_persists_metadata_for_restart`、`cache::test_record_access_does_not_persist_until_flush`、`cache::test_take_dirty_snapshot_clears_dirty`、`cache::test_snapshot_write_is_retried_after_failure` | 关停后盘上原件与轮询收敛（保留） |
| C-8.2 等待配置 | `cfg::peer_wait_cap_config__resolves_cap_or_none`、`cfg::read_timeout_config__resolves_default_and_configured_seconds`、`cfg::no_seeder_read_timeout_config__resolves_default_and_configured_seconds`、`eng::peer_discovery_window_is_capped_by_the_read_timeout`、`eng::no_seeder_piece_wait_caps_at_short_timeout` | 真实会话的等待与窗口耗时（`tc_config_06/07.sh`） |

容器八条中可隔离的部分：

- **参数/配置优先级与空值**（C-10.2，`TC-container-04/06`）：由
  `ci/tests/entrypoint_test.sh::apply_config_override` 等 shell 断言验证
  （本提交 Entrypoint Shell Tests 通过；shell 不计入 Rust 行覆盖）。
- **身份切换 / 就绪 / 早退**（C-10.5，`TC-container-01`）：入口实际断言在
  `ci/tests/entrypoint_test.sh:1608`（特权进程以脱权 argv 启动）与 `:1625` 起
  （就绪信号、退出码 7 与干净退出→1）；这是可执行 shell 判据，不是容器里
  手工观察。`src/main.rs::blocked_device_probe_*` 只覆盖退出码分类的可隔离
  分支，**不**覆盖特权降级本身。
- **挂载探测分流与单挂载点锁**：由 `src/main.rs` 的
  `blocked_device_probe_reclassifies_a_mount_failure_as_exit_100`、
  `unblocked_device_probe_keeps_a_mount_failure_generic`、
  `mountpoint_lock_is_exclusive_and_released_on_drop`、
  `mountinfo_line_detects_fuse_with_varying_optional_fields`、
  `should_attempt_direct_unmount_only_for_root` 验证（纯函数/锁，隔离）。
- **诊断流**（`TC-container-08`）：`main::log_level_arg_maps_to_tracing_level`
  只验证参数解析分流，**不**验证容器里 stderr 未被吞并/合并；非 TTY 单流、
  冻结日志前缀属运行观察，保留在 docker-build 运行列。
- 就绪的 30s 预算已有可执行断言：`ci/tests/entrypoint_test.sh` 的
  `wait_for_fuse_mount polls the full 30s budget before failing`；容器内的
  非 TTY 单流与冻结前缀仍属运行观察。
- 状态透传的真实容器观察保留在 docker-build 运行列。

## 5. 覆盖率

口径：`torrentfs` 包的**生产行**覆盖率（`src/` 内排除内联
`#[cfg(test)]`，保留未执行的零命中生产行），只运行单测目标
（`--lib --bins`），不使用 `tests/` 的集成/验收覆盖。命令由
`ci/coverage_gate.sh` 唯一定义，报告由 `ci/coverage_report.py` 计算，CI 的
`coverage` job 调用同一脚本。

```text
cargo llvm-cov --locked --lib --bins \
  --ignore-filename-regex '(^|/)libtorrent-sys/' \
  --lcov --output-path target/coverage/lcov.info
python3 ci/coverage_report.py target/coverage/lcov.info 80
```

排除项（最小封闭，逐项）：

- `libtorrent-sys/`：C++ FFI 包装与绑定层，不含本 crate 的 Rust 行为；由
  `--ignore-filename-regex` 排除。
- `tests/`、`ci/`：集成/验收与 CI 辅助程序，`--lib --bins` 不构建，不在报告内。
- 内联 `#[cfg(test)]`：位于生产源文件内，由 `ci/coverage_report.py` 按属性与
  项目边界排除，而不是按文件整片保留。
- 生成代码：本仓无构建期生成的 Rust 生产源码。
- 冻结的运行边界（报告器 **impl 块 + 具名函数 ledger**，逐项含冻结判据、运行入口
  与恢复计入条件；采样与报告不运行真实会话、不卸载边界）：
  - `src/infrastructure/download/engine.rs`：整个 `impl EngineState`（引擎循环状态，
    只能由真实 `Session` 构造），以及 `impl DownloadEngine` 中驱动会话/线程的具名
    函数（`new*`/`send`/`ensure_handle*`/`remove_handle`/`merge_trackers`/
    `get_trackers`/`read_file_range`/`get_pieces_status`/`shutdown*`/`join_engine`/
    `drop`）。运行入口为 `cargo test --test acceptance` 与 `acceptance-fuse-e2e`
    的 `test_tc_read_*.rs`/`test_tc_cache_*.rs`；恢复条件=把可隔离逻辑移到自由函数
    （`read_range_from_pieces` 已移出）。`impl DownloadEngine` 的只读快照/配置
    访问器留在分母。
  - `src/infrastructure/download/session.rs`：`impl Session`（libtorrent session
    属主）；恢复条件=提供无会话的 `Session` 替身。
  - `src/fuse/mod.rs`：`impl Filesystem`（fuser 协议适配）与 `impl TorrentFs` 中
    新建会话/线程的具名构造函数；其余只读配置访问器（`read_timeout`、
    `download_workers`、`download_queue_depth`、`to_fuse_attr`）留在分母。
- 可计量行口径（统一规则，不按文件有无 `DA` 切换）：测量面由**源码**推导——
  函数体内的语句行，含无分号的独立尾表达式（如单列 `Ok(value)`）；减去内联
  `#[cfg(test)]` 与上述 ledger。`DA` 只提供命中数：源码有、报告里没有的语句行
  按零命中计入（本 head 9 行），不因漏仪表而缩小分母。
- 非语句候选由报告器逐类打印计数（delimiter / block header / declaration /
  continuation / attribute / pattern / `use`），不进分母也不静默丢弃。
- 未出现在 lcov 的生产文件：其语句行按零命中计入，逐文件打印
  `absent from lcov; N statement lines counted as zero-hit`；本 build 均为
  纯声明文件（0 行），不按花括号或 trait 签名虚增分母。
- 真实会话回归：会新建 libtorrent 会话的单测在覆盖采样里 `#[ignore]`，由 `test`
  job 的 `Run real-session regressions (no coverage)` 步骤以
  `cargo test --lib --bins -- --ignored` 执行（只跑单测目标，不选 tracker 集成
  目标），回归仍可跑但不进覆盖分母。`test_pt_isolation_public_torrent_merges_trackers`
  经 `torrent.rs:1197` 启动真实 `Session` 并以墙钟等待，同在此列。

同口径实测（报告器逐文件行数 + ledger）：

| 版本 | 生产行分子/分母 | 比例 | 默认 80% 退出 |
|---|---|---:|---:|
| 整改前主线 `dcdc736`（`origin/main`，同一报告器） | 7693 / 10295 | 74.73% | 1 |
| 本 head（源码语句行测量面 + 具名 ledger） | 8383 / 10390 | 80.68% | 0 |

高阈值路径：`COVERAGE_MIN_LINES=95` 报 `8383 / 10390 = 80.68%`，退出 1。
该分母含 9 条源码语句行在本次构建中未仪表化、按零命中计入。
基线与候选使用同一报告器与同一命令；原始日志分别见本轮附件。

## 6. 清理与 CI

**本 PR 不做删除。** 清理前置条件：映射经代码评审确认，替代单测在 CI 通过，
且真实 FUSE/swarm/容器判据在清理后仍有可执行入口。

拟清理范围：

- 删除与替代单测重复、且没有运行判据依赖的隔离 shell 载体及其 `lib_*` 辅助件；
  删除后 `ci.yml` 中对应的 `bash -n` 引用。
- 删除注册表 `TC_IDS`/`LANDED`/`SCRIPT_FORM` 中只指向已删载体的项，保留仍有
  运行判据的 Rust 载体注册。
- **保留**每个仍须执行的运行判据载体：
  - `tc_container_01..08.sh`、`tc_recovery_03.sh`：唯一可执行入口是
    `docker-build-amd64` 的容器用例循环（`docker-build-arm64` 只构建镜像，不跑该
    循环）；删除前必须先决定是否迁移到 Rust 载体或独立运行手册；本 PR 不删。
  - `tc_ingest_01/02/03/06`、`tc_rofs_01`、`tc_read_01/04`、`tc_stats_01/02/06`、
    `tc_cache_02/03`、`tc_recovery_01/05`、`tc_seeding_02.sh`：由
    `acceptance-fuse-e2e` 实际执行，保留。
  - `test_tc_*.rs`（含 9 个无 shell 的 ID）：由 `cargo test --workspace` /
    `cargo test --test acceptance` 执行；`acceptance-fuse-e2e` 只额外点名
    `tc_negative_03` 与 `tc_recovery_0*`，并不覆盖全部 read/cache Rust 载体。
    `test_tc_seeding_04.rs` 未标 `ignore`，由 `--workspace` 选中。
- `ci/tests/session_recovery_e2e.sh` 的 `lib_fuse_harness.sh` 依赖需改为自有
  实现或保留该共享件。

CI：`.github/workflows/ci.yml` 新增 `coverage` job（Ubuntu + Debian sid 容器，
固定 Rust 1.99.1 与 `cargo-llvm-cov 0.9.4`，安装 `python3`），运行
`ci/coverage_gate.sh`；阈值正反路径由本地脚本复验。该 job 是「有检查」；是否设为
分支保护必需检查属于仓库设置，未在本 PR 改动。

## 7. 覆盖口径的封闭说明

运行边界按第 5 节的 impl 块 ledger 排除，并逐项绑定运行入口与恢复计入条件；
其余 `src/` 生产行（含未被单测加载的零命中行）全部进入分母，报告器不因文件未
出现在 lcov 而丢弃其行数。默认 80% 在本 head 退出 0，高阈值退出 1。

采样表面只取 `--lib --bins`。会构造真实 libtorrent 会话或真实卸载的用例不进入
采样：3 个非隔离构造器用例已删除，投影重建移入 `tests/restart_projection_test.rs`；
其余仍会拉起真实会话的用例以
`#[ignore = "creates a real libtorrent session; excluded from unit-coverage sampling"]`
登记，可由 `cargo test -- --ignored` 单独运行，但**不**计入单测覆盖的分子或分母。

不通过降低阈值或把运行用例计入单测来达标。
