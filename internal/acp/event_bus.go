package acp

import "github.com/AgentsHarness/capri-host/internal/eventbus"

type EventBus = eventbus.EventBus

func NewEventBus() *EventBus { return eventbus.NewEventBus() }
