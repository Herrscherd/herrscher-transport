package transport

import (
	"context"

	"github.com/Herrscherd/herrscher-contracts/memory"
)

type memoryProvisioner struct {
	proxy *MemoryProxy
}

var _ memory.Provisioner = memoryProvisioner{}

func (p memoryProvisioner) EnsureProject(ctx context.Context, key, title string) error {
	_, err := p.proxy.call(ctx, methodEnsureProject, key, title)
	return err
}

func (p memoryProvisioner) EnsureAgent(ctx context.Context, key, title string) error {
	_, err := p.proxy.call(ctx, methodEnsureAgent, key, title)
	return err
}

type memoryLocator struct {
	proxy *MemoryProxy
}

var _ memory.Locator = memoryLocator{}

func (l memoryLocator) Locate(ctx context.Context, key string) (memory.Location, error) {
	res, err := l.proxy.call(ctx, methodLocate, key)
	if err != nil {
		return memory.Location{}, err
	}
	var location memory.Location
	if err := decodeArgs(res.JsonPayload, &location); err != nil {
		return memory.Location{}, err
	}
	return location, nil
}

type memoryDeleter struct {
	proxy *MemoryProxy
}

var _ memory.Deleter = memoryDeleter{}

func (d memoryDeleter) Delete(ctx context.Context, key string) error {
	_, err := d.proxy.call(ctx, methodDelete, key)
	return err
}
