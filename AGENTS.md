# Repository Agent Instructions

## Purpose

This repository maintains existing AI coding instructions, skills, prompts, and agent definitions originally designed for GitHub Copilot.

Reuse these resources as the source of truth for repository-specific engineering practices. Apply them to Codex without duplicating their content or introducing conflicting conventions.

## Repository Instructions

- Read `.github/copilot-instructions.md` if it exists before performing repository-related tasks.
- Follow the architecture, coding conventions, development workflows, and constraints defined in that file.
- Discover additional instructions under `.github/instructions/`.
- Respect the `applyTo` frontmatter and file-matching patterns in `*.instructions.md` files.
- Read and apply relevant instructions before creating, modifying, reviewing, or testing affected files.

## Skills

Discover existing skills under `.github/skills/` and `.agents/skills/`.

When performing a task:

1. Identify available skills by inspecting their names and descriptions.
2. Select the skills relevant to the current task.
3. Read the complete `SKILL.md` of each selected skill before proceeding.
4. Follow the workflow, constraints, and validation requirements defined by the skill.
5. Load supporting references, scripts, templates, and assets when required.

Treat explicitly requested skills as mandatory.

Do not load unrelated skills unnecessarily. Resolve relative resource paths from the corresponding skill directory.

## Reusable Prompts

Discover reusable prompts under `.github/prompts/`.

When a user request matches an existing `*.prompt.md` workflow, read and apply the relevant prompt.

Adapt Copilot-specific variables, references, and tool invocations to equivalent Codex capabilities.

Do not execute unrelated prompt workflows automatically.

## Custom Agents

Discover agent definitions under `.github/agents/`.

When a task matches an existing specialized agent:

- Read the relevant agent definition.
- Adopt its responsibilities, domain knowledge, constraints, and workflow.
- Use equivalent Codex tools or subagents when available.
- Do not assume Copilot-specific agent delegation or tool capabilities are available.

## Instruction Resolution

Within the repository guidance:

- Respect applicable scoped `AGENTS.md` instructions.
- Prefer specific, task-relevant instructions over general repository conventions.
- Apply relevant skill and workflow instructions without overriding higher-priority instructions.
- When instructions materially conflict, identify the conflict and request clarification if necessary.

## Execution Guidelines

- Understand the relevant code and architecture before making changes.
- Reuse existing patterns and abstractions.
- Keep changes focused on the requested task.
- Follow repository-defined testing, formatting, and validation requirements.
- Preserve unrelated user changes.
- Do not commit, push, or deploy unless explicitly requested.
- Report assumptions, limitations, and failed validation checks.

## Compatibility

The existing GitHub Copilot resources are shared engineering guidance, not a requirement to use GitHub Copilot itself.

Translate Copilot-specific syntax, tools, commands, and workflows into equivalent Codex capabilities where possible.

If a capability is unavailable, explain the limitation and use a suitable alternative without violating the original constraints.

Do not modify or duplicate existing Copilot configuration files unless explicitly requested.

If an optional instruction directory or file does not exist, skip it and continue.