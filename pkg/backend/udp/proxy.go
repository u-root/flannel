//go:build !cgo

package udp

import (
	"context"
	"fmt"
	"log"
	"net"
	"os"
	"slices"
	"sync"

	"github.com/flannel-io/flannel/pkg/ip"
	"github.com/gopacket/gopacket"
	"github.com/gopacket/gopacket/layers"
	"golang.org/x/sync/errgroup"
)

// Route defines the next hop for a given destination
type Route struct {
	Dest    ip.IP4Net
	NextHop net.UDPAddr
}

// Routes is a map of Route, contained in a map, proteced by a mutex.
type Routes struct {
	mu     sync.RWMutex
	routes []Route
}

// NewRoutes returns an empty Routes struct.
func NewRoutes() *Routes {
	return &Routes{
		routes: []Route{},
	}
}

// Set sets a nexthop, for an IPNet.
// If one exists, it is overwritten.
// Use the oddball ip interface from flannel-io.
// TODO: get rid of it:
// it's a 2015 thing and does not contain many of the
// std improvements.
func (rt *Routes) Set(dest ip.IP4Net, nextHop ip.IP4, port int) {
	rt.mu.Lock()
	defer rt.mu.Unlock()
	u := net.UDPAddr{IP: nextHop.ToIP(), Port: port}

	for _, r := range rt.routes {
		if r.Dest.Contains(nextHop) {
			r.NextHop = u
			return
		}
	}

	rt.routes = append(rt.routes, Route{
		Dest:    dest,
		NextHop: u,
	})

}

func (rt *Routes) Get(dest ip.IP4) (net.UDPAddr, error) {
	rt.mu.Lock()
	defer rt.mu.Unlock()

	for _, r := range rt.routes {
		if r.Dest.Contains(dest) {
			return r.NextHop, nil
		}
	}

	return net.UDPAddr{}, fmt.Errorf("%v:%w", dest.String(), os.ErrNotExist)
}

func (rt *Routes) Del(dest ip.IP4Net) {
	rt.mu.Lock()
	defer rt.mu.Unlock()

	for i, r := range rt.routes {
		if dest == r.Dest {
			rt.routes = slices.Delete(rt.routes, i, i+1)
		}
	}

}

// old ugly interface. Global functions that use global data and C.

var proxy context.CancelFunc

func (n *network) runCProxy(tun *os.File, conn *net.UDPConn, ctl *os.File, tunIP ip.IP4, tunMTU int) {
	fmt.Printf("cprox %v %v %v %v %v\\n", tun, conn, ctl, tunIP, tunMTU)
	ctx, f := context.WithCancel(context.Background())
	g, _ := errgroup.WithContext(ctx)
	proxy = f
	g.Go(func() error {
		buf := make([]byte, tunMTU)
		for {
			amt, err := tun.Read(buf)
			if err != nil {
				log.Printf("tun read:%d bytes, %v", amt, err)
				continue
			}
			packet := gopacket.NewPacket(buf[:amt], layers.LayerTypeIPv4, gopacket.NoCopy)

			iph := packet.Layer(layers.LayerTypeIPv4)
			if iph == nil {
				continue
			}
			ip4, ok := iph.(*layers.IPv4)
			if !ok {
				log.Printf("can not find a *layers.IPv4 in %v", iph)
				continue
			}
			dst := ip.FromIP(ip4.DstIP)

			nh, err := n.routes.Get(dst)
			if err != nil {
				log.Printf("send net unreach!")
			}

			if ip4.TTL < 1 {
				log.Printf("%v:TTL expired", ip4)
				continue
			}
			ip4.TTL -= 1

			buffer := gopacket.NewSerializeBuffer()
			options := gopacket.SerializeOptions{
				ComputeChecksums: true,
				FixLengths:       true,
			}

			if err = gopacket.SerializeLayers(buffer, options, ip4, gopacket.Payload(ip4.Payload)); err != nil {
				log.Print(err)
				continue
			}
			log.Printf("nh is %v", nh)
			if _, err := conn.WriteToUDP(buffer.Bytes(), &nh); err != nil {
				return err
			}

		}
	})
	g.Go(func() error {
		buf := make([]byte, tunMTU)

		for {
			n, err := conn.Read(buf)
			if err != nil {
				log.Printf("conn.Recv:%d bytes, %v", n, err)
			}
			packet := gopacket.NewPacket(buf[:n], layers.LayerTypeIPv4, gopacket.NoCopy)

			iph := packet.Layer(layers.LayerTypeIPv4)
			if iph == nil {
				continue
			}
			ip4, ok := iph.(*layers.IPv4)
			if !ok {
				log.Printf("can not find a *layers.IPv4 in %v", iph)
				continue
			}
			if ip4.TTL < 1 {
				log.Printf("%v:TTL expired", ip4)
				continue
			}
			ip4.TTL -= 1

			buffer := gopacket.NewSerializeBuffer()
			options := gopacket.SerializeOptions{
				ComputeChecksums: true,
				FixLengths:       true,
			}

			if err = gopacket.SerializeLayers(buffer, options, ip4, gopacket.Payload(ip4.Payload)); err != nil {
				log.Print(err)
				continue
			}

			if _, err := tun.Write(buffer.Bytes()); err != nil {
				return err
			}

		}
	})

	if err := g.Wait(); err != nil {
		log.Print(err)
	}
}

// I like the smell of C in my Go. Oh wait no I don't.

func setRoute(ctl *os.File, dst ip.IP4Net, nextHopIP ip.IP4, nextHopPort int) {
	panic("setroute")
}

func removeRoute(ctl *os.File, dst ip.IP4Net) {
	panic("removeRoute")

}

func stopProxy(ctl *os.File) {
	proxy()
}

