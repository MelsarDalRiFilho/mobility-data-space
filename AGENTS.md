# Repository Guidelines

## Project Structure & Module Organization

The repository is in its initial setup. Source, test, and asset directories are still to be established. When introducing a module, follow its framework's directory layout and document where its source, tests, and assets live. The root `.gitignore` excludes `_aux_dev/`, which holds local development notes. Put shared setup instructions in a tracked README so contributors can use them from a clean checkout.

## Build, Test, and Development Commands

Project build, test, and startup commands are pending the first implementation. When adding a runnable module, document its prerequisites, dependency installation, and exact build, test, and local startup commands in the README. Run those commands from the documented directory. To review the current workspace, run `git status --short`. Use `git diff --check` and `git diff --cached --check` to check unstaged and staged changes for whitespace errors.

## Coding Style & Naming Conventions

Follow the chosen language's formatter for indentation and naming when adding the first module. Keep any formatter and linter configuration with the code so contributors can reproduce the same checks. Use descriptive module and file names that reflect their responsibilities.

## Testing Guidelines

The first implementation should document its test framework, test file naming pattern, and the command for running the suite. Add regression tests for bug fixes once a suite is available, and run the relevant checks before opening a pull request. A coverage threshold is yet to be defined.

## Commit & Pull Request Guidelines

Git history is empty. Start with short, imperative commit subjects such as `Add contributor guidelines`. In pull requests, summarize the change and why it matters, list the checks you ran, and link the issue when one exists. Include screenshots when the change affects a user interface.

## Instruções do Mobility Data Space

- Leia primeiro o plano mestre, o roadmap, a arquitetura, os contratos, o guia de custo e segurança e o progresso em `docs/`.
- Trabalhe em um laboratório por vez. Antes de implementar, analise pré-requisitos e estado do repositório, apresente o plano, riscos e custos e aguarde aprovação. Ao encerrar, registre evidências e aguarde autorização para abrir o próximo laboratório.
- Aplique Spec-Driven Development. Defina objetivos, contratos e critérios de aceitação antes do código. Explique em português. Escreva código, identificadores, contratos e comentários técnicos em inglês.
- Use type hints, configuração externa, testes, logs estruturados, tratamento explícito de erros e retries limitados. Use Bash com verificação de erros. Prefira AWS CLI para o provisionamento inicial e boto3 quando fizer sentido na aplicação. Mantenha diagramas Mermaid, ADRs e contratos versionados.
- Valide perfil, conta e região antes das operações AWS. A checagem de identidade por STS verifica a conta pretendida. Use menor privilégio, identidades não root e credenciais temporárias. Nunca solicite segredos no chat, publique chaves privadas, altere credenciais sem autorização ou desative aprovações e sandbox.
- Obtenha aprovação explícita antes de criar, alterar ou excluir recursos AWS. Apresente custos, minimize volumes e recursos persistentes, registre identificadores em evidências privadas quando necessário e planeje a limpeza. Preserve recursos preexistentes e nunca automatize exclusões destrutivas.
- Registre separadamente o planejado, implementado localmente, testado localmente, provisionado na AWS, validado na AWS e concluído. Confirme comandos, disponibilidade, limitações e preços na documentação oficial da AWS.
