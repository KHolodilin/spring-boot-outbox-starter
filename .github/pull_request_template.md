## Summary

<!-- What does this PR change and why? -->

## Related issues

<!-- Link issues: Fixes #123, Relates to #456 -->

## Type of change

- [ ] Bug fix (non-breaking change that fixes an issue)
- [ ] New feature (non-breaking change that adds functionality)
- [ ] Breaking change (fix or feature that would cause existing behavior to change)
- [ ] Documentation update
- [ ] Refactoring / chore

## Affected modules

- [ ] `outbox-core`
- [ ] `outbox-persistence-jdbc`
- [ ] `outbox-queue-memory`
- [ ] `outbox-queue-redis`
- [ ] `outbox-spring-boot-starter` (Spring Boot 4.x)
- [ ] `outbox-spring-boot-starter-boot3` (Spring Boot 3.2+)
- [ ] `outbox-demo-kafka`
- [ ] `outbox-demo-rest`
- [ ] docs / CI / other

## Test plan

<!-- How was this tested? -->

- [ ] `mvn clean verify`
- [ ] Boot 3 profiles, if the Boot 3 starter changed: `mvn verify -pl outbox-spring-boot-starter-boot3 -am -P boot3-34` and `-P boot3-latest`
- [ ] Manual testing (describe below)

**Manual steps (if any):**

```bash
# e.g. mvn -pl outbox-demo-kafka spring-boot:run
```

## Checklist

- [ ] Code follows existing project conventions
- [ ] `mvn spotless:apply` was run if Java sources changed
- [ ] Tests added or updated where appropriate
- [ ] Library modules still meet the 95% line-coverage check
- [ ] Public API or README updated if user-facing behavior changed
- [ ] No secrets or environment-specific credentials committed
- [ ] Schema or compatibility notes updated if applicable
