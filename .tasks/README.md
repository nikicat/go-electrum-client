# Tasks

The open tasks of this project, one Markdown file each. You can edit them by
hand, and the [tasks plugin](https://github.com/nikicat/claude-tasks) for
Claude Code keeps them up to date. The plugin's
[`SKILL.md`](https://github.com/nikicat/claude-tasks/blob/main/skills/tasks/SKILL.md)
holds the rules for the format and the workflow.

## Layout

Each task is a file named `xxxxx-short-slug.md`, where `xxxxx` is the task's
id. A reference to it is written `Txxxxx`.

```markdown
---
status: todo                   # todo | doing
deps: [Tc9wdr, other#Tm3xaj]   # optional: the tasks this one waits on
due: 2026-11-07                # optional
tags: [backend]                # optional
---
# Title

## Goal
## Decisions
## Ruled out
## State
## Next
```

## Closing a task

Delete its file in the change that resolves it. With git, the file stays in
history.
