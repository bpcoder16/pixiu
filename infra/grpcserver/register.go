package grpcserver

import (
	"errors"
	"fmt"
	"reflect"
	"slices"

	"google.golang.org/grpc"
	"google.golang.org/protobuf/reflect/protoreflect"
)

const (
	healthServiceName            = "grpc.health.v1.Health"
	reflectionV1ServiceName      = "grpc.reflection.v1.ServerReflection"
	reflectionV1AlphaServiceName = "grpc.reflection.v1alpha.ServerReflection"
)

// RegisterFunc 在 New 内串行登记业务服务。Registrar 仅在回调期间可用。
type RegisterFunc func(grpc.ServiceRegistrar) error

// registration 将待注册的服务描述符与业务实现配对。
type registration struct {
	// desc 保存服务全名和 RPC 方法等描述信息的快照。
	desc grpc.ServiceDesc
	// impl 保存实现生成代码所要求的服务接口的对象。
	impl any
}

// registrar 在 New 的注册回调期间收集并预检服务。
type registrar struct {
	// services 按服务全名保存通过预检的注册记录。
	services map[string]registration
	// err 保存首个预检错误，由 New 在回调结束后检查。
	err error
}

// RegisterService 没有错误返回值。先收集并保留首个错误，避免 grpc-go
// 在重复注册或实现类型不匹配时调用 Fatalf 终止宿主进程。
func (r *registrar) RegisterService(desc *grpc.ServiceDesc, impl any) {
	if r.err != nil {
		return
	}
	if desc == nil {
		r.err = errors.New("grpcserver: nil service descriptor")
		return
	}
	name := desc.ServiceName
	if _, ok := r.services[name]; ok {
		r.err = fmt.Errorf("grpcserver: duplicate service %q", name)
		return
	}
	if err := validateService(desc, impl); err != nil {
		r.err = fmt.Errorf("grpcserver: service %q: %w", name, err)
		return
	}
	// 描述符由调用方持有，后续登记不能改写已通过预检的名称或方法。
	snapshot := *desc
	snapshot.Methods = slices.Clone(desc.Methods)
	snapshot.Streams = slices.Clone(desc.Streams)
	r.services[name] = registration{desc: snapshot, impl: impl}
}

func validateService(d *grpc.ServiceDesc, impl any) error {
	if !protoreflect.FullName(d.ServiceName).IsValid() {
		return errors.New("invalid service name")
	}
	// 为后续内置的健康检查和服务反射预留这些服务全名。
	switch d.ServiceName {
	case healthServiceName, reflectionV1ServiceName, reflectionV1AlphaServiceName:
		return errors.New("reserved service name")
	}
	// 生成代码用指向接口的类型化空指针声明 HandlerType。
	t := reflect.TypeOf(d.HandlerType)
	if t == nil || t.Kind() != reflect.Pointer || t.Elem().Kind() != reflect.Interface {
		return errors.New("handler type must point to an interface")
	}
	v := reflect.ValueOf(impl)
	if !v.IsValid() || !v.Type().Implements(t.Elem()) {
		return fmt.Errorf("handler %T does not implement %v", impl, t.Elem())
	}
	switch v.Kind() {
	case reflect.Pointer, reflect.Func, reflect.Map, reflect.Slice, reflect.Chan:
		if v.IsNil() {
			return errors.New("nil handler")
		}
	default:
		// 其他类型跳过 nil 检查，继续校验 RPC 方法。
	}

	// grpc-go 按同一个方法名空间分发 Unary 和 Stream，重名会覆盖已有方法。
	names := make(map[string]bool, len(d.Methods)+len(d.Streams))
	check := func(name string, missing bool) error {
		if missing || !protoreflect.Name(name).IsValid() {
			return fmt.Errorf("invalid method or nil handler %q", name)
		}
		if names[name] {
			return fmt.Errorf("duplicate method %q", name)
		}
		names[name] = true
		return nil
	}
	for _, method := range d.Methods {
		if err := check(method.MethodName, method.Handler == nil); err != nil {
			return err
		}
	}
	for _, stream := range d.Streams {
		if err := check(stream.StreamName, stream.Handler == nil); err != nil {
			return err
		}
	}
	return nil
}
