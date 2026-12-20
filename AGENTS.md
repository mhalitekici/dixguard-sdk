# dixguard-sdk repository instructions

This scope covers the entire repository. The SDK maps to the private remote https://github.com/mhalitekici/dixguard-sdk.git. The platform maps to the private remote https://github.com/mhalitekici/dixguard.git.

- Verify the repository, remote, branch, status, and recent history before Git changes. Preserve existing history and unrelated local work.
- Make cohesive conventional commits after verification, including relevant tests and documentation. Record actual authorship, timestamps, and test results. Never fabricate history or create empty milestone commits.
- Push verified changes to the matching private repository on an appropriate existing or named development branch. Use pull requests when branch protections require them. Never force-push, reset destructively, bypass protection, or change visibility.
- Stage explicit files and exclude credentials, local environment files, private keys, token files, database dumps, environments, caches, node_modules, and generated artifacts. Review the staged diff for secrets.
- Keep protocol changes coordinated with the other repository. Report push or CI blockers without disclosing secrets.
- Publish to PyPI, make public releases, or deploy externally only with explicit authorization.
