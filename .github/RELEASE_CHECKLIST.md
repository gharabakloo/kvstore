# Release Checklist

Use this checklist when preparing a new release.

## Pre-Release

### Code Quality
- [ ] All tests pass: `make test`
- [ ] Linter passes: `make lint`
- [ ] Code coverage is adequate: `make test-coverage`
- [ ] Benchmarks run without regression: `make bench`
- [ ] No security vulnerabilities (run `go list -json -m all | nancy sleuth`)

### Documentation
- [ ] README.md is up to date
- [ ] CHANGELOG.md updated with new version
- [ ] API documentation is current
- [ ] CLAUDE.md reflects any architectural changes
- [ ] Migration guide written (if breaking changes)

### Testing
- [ ] Manual testing in local cluster
- [ ] Docker compose cluster tested
- [ ] Different configuration profiles tested
- [ ] Upgrade path tested (if applicable)
- [ ] Performance benchmarks recorded

### Version Bump
- [ ] Update version in relevant files
- [ ] Update version in docker-compose.yaml
- [ ] Update version in Makefile
- [ ] Update go.mod if needed

## Release

### Git Operations
- [ ] Create release branch: `git checkout -b release/vX.Y.Z`
- [ ] Commit all changes: `git commit -am "Prepare vX.Y.Z release"`
- [ ] Tag release: `git tag -a vX.Y.Z -m "Release vX.Y.Z"`
- [ ] Push branch: `git push origin release/vX.Y.Z`
- [ ] Push tag: `git push origin vX.Y.Z`

### GitHub Release
- [ ] Create GitHub release from tag
- [ ] Copy CHANGELOG entry to release notes
- [ ] Upload binary artifacts (if applicable)
- [ ] Mark as pre-release (if applicable)

### Verification
- [ ] Download and test release artifacts
- [ ] Verify Docker image builds
- [ ] Check documentation renders correctly on GitHub

## Post-Release

### Announcements
- [ ] Update project website (if applicable)
- [ ] Announce on social media
- [ ] Update package registries

### Housekeeping
- [ ] Merge release branch to main
- [ ] Close milestone (if using)
- [ ] Archive completed project boards
- [ ] Update roadmap

### Monitoring
- [ ] Monitor for issues in the first 48 hours
- [ ] Check GitHub issue tracker for release-related bugs
- [ ] Respond to community feedback

## Version Numbers

Follow [Semantic Versioning](https://semver.org/):

- **MAJOR** version: Incompatible API changes
- **MINOR** version: Backwards-compatible new features
- **PATCH** version: Backwards-compatible bug fixes

### Pre-release versions
- Alpha: `vX.Y.Z-alpha.N` (internal testing)
- Beta: `vX.Y.Z-beta.N` (public testing)
- RC: `vX.Y.Z-rc.N` (release candidate)

## Emergency Hotfix Process

For critical bugs in production:

1. Create hotfix branch from release tag: `git checkout -b hotfix/vX.Y.Z+1 vX.Y.Z`
2. Fix the bug with minimal changes
3. Test thoroughly
4. Update CHANGELOG
5. Tag and release: `vX.Y.Z+1`
6. Merge back to main and develop branches
