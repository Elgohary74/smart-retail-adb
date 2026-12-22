# AGENTS.md

## Project Overview

This is an undergraduate course project about building a simple database system incrementally across six project milestones.

## Workflow

1. **Check Milestones and Issues on GitHub**
   - Fetch the milestones and their issues from the GitHub repository using `gh`.
   - Each milestone is divided into issues assigned to teammates.
   - **Only take issues assigned to me** (the authenticated GitHub user, `--assignee @me`). Do not work on unassigned issues or issues assigned to other teammates unless explicitly asked.

2. **Branching and Planning**
   - Create a new git branch for the issue before making changes (e.g., `issue-<number>-<short-slug>`).
   - Always write a detailed plan of what you will work on before implementing changes.

3. **Implementation Guidelines**
   - Implement what is required by the issue, and keep changes focused on that issue.
   - Write the code as simple as possible — this is an undergraduate course project.
   - Make the code clear and readable.
   - Do not overengineer (avoid unnecessary abstractions, layers, or speculative features).
   - Always run and check the tests.
   - Always make clear git commits for the work.

4. **Documentation (`docs/`)**
   - Keep all documentation files inside the `docs/` directory.
   - **Ignore `docs/architecture.md`** (lowercase). Do not read, rely on, or update it — always work with **`docs/ARCHITECTURE.md`** instead.
   - Maintain `docs/ARCHITECTURE.md` with:
     - The detailed current project architecture
     - The full project structure (tracked files, directories, and runtime data layout)
     - A clear explanation of what every file and directory does
     - Mermaid diagrams illustrating the architecture and key flows/components
   - Maintain `docs/STUDENTS.md` as a detailed guide (not just an overview) that covers every part of the project and how it works, written in clear, simple language suited for undergraduate students so they can understand and explain the codebase.
   - Always update the documentation files in `docs/` whenever working on an issue or making edits to the code.

5. **Pull Request and Approval**
   - When finished, push the branch and open a pull request on GitHub that solves the issue (linking the issue, e.g., `Closes #<number>`).
   - Wait for review and approval — do not merge the PR yourself.
   - **Do not delete the branch after approval or merge.** Keep the branch (both locally and on GitHub).
