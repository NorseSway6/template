package positionstream

import (
	"testing"
	"time"

	"github.com/NorseSway6/template.git/internal/domain/trip"
)

func TestHubPublishesToAllSubscribersAndClosesTrip(t *testing.T) {
	hub := New()
	first, err := hub.Subscribe("trip-1")
	if err != nil {
		t.Fatalf("Subscribe() first error = %v", err)
	}
	second, err := hub.Subscribe("trip-1")
	if err != nil {
		t.Fatalf("Subscribe() second error = %v", err)
	}

	position := &trip.Position{TripID: "trip-1", ID: "1"}
	hub.Publish(position)
	for name, subscription := range map[string]*Subscription{"first": first, "second": second} {
		select {
		case got := <-subscription.Positions:
			if got != position {
				t.Errorf("%s subscriber got %#v, want %#v", name, got, position)
			}
		case <-time.After(time.Second):
			t.Errorf("%s subscriber did not receive position", name)
		}
	}

	hub.CloseTrip("trip-1")
	for name, subscription := range map[string]*Subscription{"first": first, "second": second} {
		select {
		case _, ok := <-subscription.Positions:
			if ok {
				t.Errorf("%s subscriber position channel remained open", name)
			}
		case <-time.After(time.Second):
			t.Errorf("%s subscriber was not closed after trip finish", name)
		}
		subscription.Close()
	}
}

func TestHubClosesOnlySlowSubscriberWhenBufferIsFull(t *testing.T) {
	hub := New()
	slow, err := hub.Subscribe("trip-1")
	if err != nil {
		t.Fatalf("Subscribe() slow error = %v", err)
	}
	fast, err := hub.Subscribe("trip-1")
	if err != nil {
		t.Fatalf("Subscribe() fast error = %v", err)
	}

	for i := 0; i < 16; i++ {
		hub.Publish(&trip.Position{TripID: "trip-1", ID: "position"})
		<-fast.Positions
	}
	hub.Publish(&trip.Position{TripID: "trip-1", ID: "overflow"})

	select {
	case <-slow.Overflow:
	case <-time.After(time.Second):
		t.Fatal("slow subscriber was not closed after buffer overflow")
	}
	for range slow.Positions {
	}

	select {
	case got := <-fast.Positions:
		if got.ID != "overflow" {
			t.Fatalf("fast subscriber got position %q, want overflow item", got.ID)
		}
	case <-time.After(time.Second):
		t.Fatal("fast subscriber did not receive item that overflowed slow subscriber")
	}

	next := &trip.Position{TripID: "trip-1", ID: "next"}
	hub.Publish(next)
	select {
	case got := <-fast.Positions:
		if got != next {
			t.Errorf("fast subscriber got %#v, want %#v", got, next)
		}
	case <-time.After(time.Second):
		t.Fatal("slow subscriber blocked delivery to fast subscriber")
	}
	slow.Close()
	fast.Close()
	hub.Close()
}

func TestHubCloseReleasesSubscriptionsAndRejectsNewOnes(t *testing.T) {
	hub := New()
	subscription, err := hub.Subscribe("trip-1")
	if err != nil {
		t.Fatalf("Subscribe() error = %v", err)
	}
	hub.Close()

	select {
	case _, ok := <-subscription.Positions:
		if ok {
			t.Fatal("position channel remained open after hub close")
		}
	case <-time.After(time.Second):
		t.Fatal("hub close did not close subscription")
	}
	if _, err := hub.Subscribe("trip-2"); err != ErrClosed {
		t.Fatalf("Subscribe() error = %v, want %v", err, ErrClosed)
	}
	subscription.Close()
}
