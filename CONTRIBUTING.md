# Contributing to KVStore

First off, thank you for considering contributing to KVStore! It's people like you that make this project better.

## Code of Conduct

This project and everyone participating in it is governed by our Code of Conduct. By participating, you are expected to uphold this code. Please report unacceptable behavior to the project maintainers.

## How Can I Contribute?

### Reporting Bugs

Before creating bug reports, please check the existing issues to avoid duplicates. When you create a bug report, include as many details as possible:

- **Use a clear and descriptive title**
- **Describe the exact steps to reproduce the problem**
- **Provide specific examples** to demonstrate the steps
- **Describe the behavior you observed** and what you expected to see
- **Include logs, screenshots, or error messages** if applicable
- **Specify your environment**: OS, Go version, cluster size, configuration

**Bug Report Template:**
```markdown
**Description**
A clear description of what the bug is.

**To Reproduce**
Steps to reproduce the behavior:
1. Start cluster with config '...'
2. Execute command '...'
3. Observe error '...'

**Expected Behavior**
What you expected to happen.

**Actual Behavior**
What actually happened.

**Environment**
- OS: [e.g., Ubuntu 22.04]
- Go Version: [e.g., 1.25]
- KVStore Version: [e.g., v1.0.0]
- Cluster Size: [e.g., 3 nodes]

**Logs**
```
Include relevant log output
```
```

### Suggesting Enhancements

Enhancement suggestions are tracked as GitHub issues. When creating an enhancement suggestion:

- **Use a clear and descriptive title**
- **Provide a detailed description** of the suggested enhancement
- **Explain why this enhancement would be useful** to most users
- **List any similar features** in other distributed databases
- **Specify if this is a breaking change**

### Pull Requests

1. **Fork the repository** and create your branch from `main`
2. **Follow the coding style** of the project (see below)
3. **Add tests** for any new functionality
4. **Update documentation** if you're changing behavior
5. **Ensure all tests pass**: `make test`
6. **Run the linter**: `make lint`
7. **Write a clear commit message** describing your changes

**Pull Request Template:**
```markdown
**Description**
Brief description of what this PR does.

**Related Issue**
Fixes #123

**Changes Made**
- Added feature X
- Fixed bug Y
- Updated documentation Z

**Testing**
- [ ] Added unit tests
- [ ] Added integration tests
- [ ] Manually tested in local cluster
- [ ] All existing tests pass

**Checklist**
- [ ] Code follows project style guidelines
- [ ] Self-review completed
- [ ] Comments added for complex logic
- [ ] Documentation updated
- [ ] No breaking changes (or documented if unavoidable)
```

## Development Setup

### Prerequisites
- Go 1.25 or later
- Make
- golangci-lint (optional, for linting)

### Building from Source

```bash
# Clone your fork
git clone https://github.com/YOUR_USERNAME/kvstore.git
cd kvstore

# Add upstream remote
git remote add upstream https://github.com/ORIGINAL_OWNER/kvstore.git

# Build
make build

# Run tests
make test
```

### Development Workflow

```bash
# Create a feature branch
git checkout -b feature/my-new-feature

# Make changes and commit
git add .
git commit -m "Add my new feature"

# Keep your branch updated
git fetch upstream
git rebase upstream/main

# Push to your fork
git push origin feature/my-new-feature

# Create pull request on GitHub
```

## Coding Style

### Go Style Guidelines

We follow standard Go conventions:

- **Use `gofmt`** for formatting: `make fmt`
- **Follow effective Go**: https://golang.org/doc/effective_go
- **Use meaningful variable names**: Prefer clarity over brevity
- **Keep functions focused**: One function, one responsibility
- **Avoid premature optimization**: Optimize when profiling shows need

### Project-Specific Rules

From `.claude/rules/go_project_rules.md`:

1. **Language**: Go 1.22+
2. **Formatting**: gofmt, golangci-lint clean
3. **Interfaces**: Avoid unnecessary interfaces
4. **Structure**:
   - `cmd/` for main entrypoints
   - `internal/` for private packages
   - `pkg/` only if reusable
5. **Error Handling**:
   - Wrap errors with `%w`: `fmt.Errorf("context: %w", err)`
   - No panic in libraries
6. **Concurrency**:
   - Use channels for ownership transfer
   - Protect shared state with mutex
   - Avoid goroutine leaks

### Code Examples

**Good:**
```go
// GetNode retrieves a node by ID.
// Returns nil if the node doesn't exist.
func (r *Ring) GetNodeByID(id string) *Node {
    r.mu.RLock()
    defer r.mu.RUnlock()
    return r.nodes[id]
}
```

**Bad:**
```go
// get node
func (r *Ring) GetNode(i string) *Node {
    r.mu.RLock()
    n := r.nodes[i] // no defer unlock!
    r.mu.RUnlock()
    return n
}
```

## Testing

### Writing Tests

- **Unit tests**: Test individual components in isolation
- **Integration tests**: Test interactions between components
- **Table-driven tests**: Use for multiple similar test cases

**Example:**
```go
func TestRingAddNode(t *testing.T) {
    tests := []struct {
        name string
        node *Node
        want int // expected size
    }{
        {"add first node", &Node{ID: "node1"}, 1},
        {"add second node", &Node{ID: "node2"}, 2},
        {"add duplicate", &Node{ID: "node1"}, 2}, // no change
    }

    ring := NewRing(150, nil)
    for _, tt := range tests {
        t.Run(tt.name, func(t *testing.T) {
            ring.AddNode(tt.node)
            if got := ring.Size(); got != tt.want {
                t.Errorf("Size() = %v, want %v", got, tt.want)
            }
        })
    }
}
```

### Running Tests

```bash
# Run all tests
make test

# Run specific package
go test -v ./pkg/storage

# Run with coverage
make test-coverage

# Run with race detector
go test -race ./...

# Run benchmarks
make bench
```

## Documentation

### Code Comments

- **Public APIs**: Must have godoc comments
- **Complex logic**: Add explanatory comments
- **TODOs**: Use `// TODO: description` format

**Example:**
```go
// NewRing creates a new consistent hash ring with the specified number
// of virtual nodes per physical node. The hashFunc is used to hash keys
// and node identifiers. If hashFunc is nil, DefaultHash is used.
//
// Virtual nodes improve distribution balance. A typical value is 150-300
// per physical node. Higher values provide better balance but increase
// memory usage.
func NewRing(virtualNodes int, hashFunc HashFunc) *Ring {
    // ...
}
```

### Updating Documentation

When making changes that affect user-facing behavior:

1. Update `README.md` if changing CLI, API, or configuration
2. Update `CLAUDE.md` if changing architecture or internal patterns
3. Add/update code comments for public APIs
4. Consider adding examples to documentation

## Commit Messages

### Format

```
<type>(<scope>): <subject>

<body>

<footer>
```

### Types
- `feat`: New feature
- `fix`: Bug fix
- `docs`: Documentation only
- `style`: Code style changes (formatting, etc.)
- `refactor`: Code refactoring
- `perf`: Performance improvement
- `test`: Adding or updating tests
- `chore`: Maintenance tasks

### Examples

**Good:**
```
feat(storage): add bloom filter to reduce disk reads

Implement bloom filters for SSTables to avoid unnecessary disk I/O
when searching for non-existent keys. This improves read performance
for workloads with many misses.

Closes #42
```

**Bad:**
```
fixed stuff
```

## Release Process

Releases are managed by maintainers:

1. Version bump in `go.mod` and relevant files
2. Update `CHANGELOG.md` with release notes
3. Create git tag: `git tag -a v1.0.0 -m "Release v1.0.0"`
4. Push tag: `git push origin v1.0.0`
5. GitHub Actions builds and publishes release artifacts

## Architecture Decisions

For significant changes:

1. Open an issue for discussion first
2. Describe the problem and proposed solution
3. Consider trade-offs and alternatives
4. Wait for maintainer feedback before implementing

## Getting Help

- **Issues**: For bugs and feature requests
- **Discussions**: For questions and ideas
- **CLAUDE.md**: For architecture and development patterns

## Recognition

Contributors will be recognized in:
- `README.md` acknowledgments section
- Release notes for significant contributions
- GitHub contributors page

Thank you for contributing! 🎉
