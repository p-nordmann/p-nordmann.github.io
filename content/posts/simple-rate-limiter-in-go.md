---
title: "Writing a simple rate limiter in Go"
date: 2025-01-19T11:45:26+01:00
draft: true
---

# Writing a simple rate limiter in Go

I once was faced with a deceptively simple problem: writing a very basic rate limiter in Go. I feel like this is the single hardest toy-like algorithmic problem I ever faced and it has been haunting me ever since. Today, I will solve it once and for all.

The final code can be found in [p-nordmann/limiters](https://github.com/p-nordmann/limiters).

## Stating the problem

The goal is to write a reservoir-like rate limiter with the following interface:

```Go
import "context"

type Limiter interface {
	Limit(ctx context.Context) error
}
```

Consumers will call the `Limit` function, which will hang until a token is available, or the context is cancelled.

The implementation must meet the following requirements:
- Must be thread-safe.
- Must have a constant memory footprint.
- Must be garbage-collectible.

Bonus points if:
- It is lock-free.

The limiter will have two parameters: the total size of the reservoir (the number of max / starting tokens) and the refill duration (time to wait before each token is refilled). The limiter can only refill one token at once.

**Example:** I have a limiter with 4 tokens, which take 1 second to refill. I use two tokens in burst. I don't have to wait (`Limit` will return immediately for both calls). One second after the burst, one token will be refilled. Two seconds after the burst, the other token will be refilled.

## Naive approach

Let's start by writing the first thing that comes to mind. From the problem, we define the following data structure:

```Go
import (
    "sync"
    "time"
)

type naiveLimiter struct {
    maxTokens int
    refillDuration time.Duration
    availableTokens int
    tokenLock sync.Mutex 
}
```

The limiter keeps track of the two parameters, keeps track of the number of currently available tokens and has a mutex to make sure `availableTokens` updates are correctly synchronized. What could go wrong with this approach?

### The 'Limit' function

Let's write the `Limit` function.

```Go
func (l *naiveLimiter) Limit(ctx context.Context) error {
    // If a token is available, use it.
    l.tokenLock.Lock()
    if l.availableTokens > 0 {
        l.availableTokens--
        l.tokenLock.Unlock()
        return nil
    }
    l.tokenLock.Unlock()
    
    // Here, no token is available, we must wait for one to get available.
    select {
        case ctx.Done():
            return ctx.Error()
        case ?:
            // How do we know when a token is available?
    }
}
```

As you can see, in case there are tokens available, this is simple. In the other case, it gets tricky... We need to start refilling tokens.

One could get tempted to wait for `l.refillDuration` inside the `Limit` function. However, multiple consumers could be waiting for tokens concurrently, and we can only refill one token at a time, so this cannot be a solution. We must centralize refills.

### The `refillTokens` routine

We will use a centralized `refillTokens` routine, which job will be to refill tokens as they get consumed. A naive approach consists in waiting for ticks:

```Go
func (l *naiveLimiter) refillTokens() {
	ticker := time.NewTicker(l.refillDuration)
	for range ticker.C {
        l.tokenLock.Lock()
        if l.availableTokens < l.maxTokens {
            l.availableTokens++
        }
        l.tokenLock.Unlock()
	}
}
```

This way, we will refill tokens at a regular rate when they are missing.

Two issues, though:
- First, this is not garbage-collectible as, once launched, the `refillTokens` routine will run forever.
- Second, tokens can be refilled faster than `l.refillDuration`. For instance, if the first token is consumed just before a tick happens, it will be refilled immediately.

We will continue with this design in order to illustrate the problem, but keep in mind that this "naive solution" is actually not a valid solution.

### Waiting for refilled tokens

If we get back to the `Limit` function, we can now wait for available tokens. Currently, nothing can signal when a new token is available. As a very naive approach, we will perform polling on `l.availableTokens` until we see a positive value.

```Go
var arbitraryDuration time.Duration

func (l *naiveLimiter) Limit(ctx context.Context) error {
    // ...

    // We can wait for an arbitrary duration, let's use the refill duration anyway.
	ticer := time.NewTicker(l.refillDuration)
	for {
		select {
		case <-ctx.Done():
			return ctx.Err()
		case <-ticker.C:
			l.tokenLock.Lock()
			if l.availableTokens > 0 {
				l.availableTokens--
				l.tokenLock.Unlock()
				return nil
			}
			l.tokenLock.Unlock()
		}
	}
}
```

Now, we just need ignition.

### Starting the limiter

Let's write the constructor for the naive limiter.

```Go
func NewNaiveLimiter(maxTokens int, refillDuration time.Duration) Limiter {
    l := &naiveLimiter{
        maxTokens: maxTokens,
        refillDuration: refillDuration,
        availableTokens: maxTokens,
    }
    go l.refillTokens()
    return l
}
```

And we have our first working solution! 🥳

### Discussion

Pros:
- It implements the requested interface.
- It is simple.
- It is thread-safe (trust me, bro).
- It has a constant memory footprint.

Cons:
- It does not always wait for the refill duration to refill.
- It is not garbage-collectibe.
- It is not lock-free.

TODO discussion

## Garbage-collectible limiter

Let's not worry about the issues with the refill durations right now. First, we will adress the garbage-collectibleness issue of the naive solution.

The naive limiter cannot be garbage-collected because it comes with a never-ending goroutine. We can improve that by closing the routine when there is nothing to refill.

```Go
func (l *collectibleLimiter) refillTokens() {
	ticker := time.NewTicker(l.refillDuration)
	for range ticker.C {
		l.tokenLock.Lock()
		if l.availableTokens < l.maxTokens {
			l.availableTokens++
		}
		if l.availableTokens == l.maxTokens {
			l.tokenLock.Unlock()
			ticker.Stop()
			return
		}
		l.tokenLock.Unlock()
	}
}
```

Note that with the implementation above, we return just after filling 

With this update, we don't want to launch the refill goroutine from the constructor but from the `Limit` function instead.

```Go
func NewCollectibleLimiter(maxTokens int, refillDuration time.Duration) Limiter {
	l := &collectibleLimiter{
		maxTokens:       maxTokens,
		refillDuration:  refillDuration,
		availableTokens: maxTokens,
	}
	return l
}
```

We will only launch the refill goroutine when we consume the first token of a full reservoir. This way, we will only have one refill goroutine active at once.

```Go
func (l *collectibleLimiter) Limit(ctx context.Context) error {
	l.tokenLock.Lock()

	// We start refilling when the reservoir is full.
	if l.availableTokens == l.maxTokens {
		l.availableTokens--
		go l.refillTokens()
		l.tokenLock.Unlock()
		return nil
	}

	if l.availableTokens > 0 {
		l.availableTokens--
		l.tokenLock.Unlock()
		return nil
	}

	l.tokenLock.Unlock()

	// ...
}
```