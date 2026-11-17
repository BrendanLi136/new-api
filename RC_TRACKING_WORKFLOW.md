# RC 版本跟踪工作流

本仓库采用「基于 rc tag 改造、每个新 rc 合并一次」的分支策略。本文档记录该策略的操作流程。

## 现状

| 项目 | 值 |
| --- | --- |
| 开发分支 | `dev/rc-track` |
| 当前基线 | `v1.0.0-rc.51`（当前最新 rc） |
| 上游 tag | 只读，仅作合并基线，不直接在其上开发 |
| 改造范围 | 待确认 |

## 日常改造

所有改造提交到 `dev/rc-track`，不要直接提交到 `main` 或在 tag 上改代码。

```bash
git switch dev/rc-track
# 改造、测试
git add . && git commit -m "..."
```

## 新 rc 发布时的合并流程

假设新版本为 `v1.0.0-rc.52`：

```bash
# 1. 显式拉取 tag（普通 fetch 不一定更新 tag）
git fetch origin --tags

# 2. 确认最新 rc 版本号
git tag -l 'v1.0.0-rc.*' --sort=-v:refname | head -5

# 3. 切到开发分支，确保工作区干净
git switch dev/rc-track
git status   # 应无未提交改动

# 4. 把新 rc 合并进来
git merge v1.0.0-rc.52

# 5. 解决冲突（如有）→ git add → git commit
# 6. 更新本文档「当前基线」为 v1.0.0-rc.52
# 7. 验证通过后推送
git push origin dev/rc-track
```

## 约定与原因

- **用 `merge`，不用 `rebase`**：这是长期跟踪分支，`rebase` 会改写已发布提交的历史，协作或已 push 后易出问题；`merge` 保留「何时吸收了哪个 rc」的清晰记录，冲突只解决一次。
- **只合并 rc tag，不合并 `origin/main`**：main 每天变动，合并它等于把未发布内容拉进来，违背「按 rc 节奏走」的初衷。tag 是稳定发布点，正是所需基线。
- **隔离改造代码**：定制逻辑尽量放进独立文件 / service，少改上游原有文件，减少每次合并的冲突面。
- **保持小步提交**：便于定位是哪个 rc 引入的问题。

## 基线切换

待 `v1.0.0` 正式版发布后，评估并切换跟踪基线从 rc 到正式版 tag，届时更新本文档。

## 改造范围

（待用户确认后填写）
