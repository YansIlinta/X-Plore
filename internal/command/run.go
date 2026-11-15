// Package command 使各角色共享配置检查，避免入口各自解释能力表。
package command

import (
	"flag"
	"fmt"
	"io"
	"os"

	"github.com/YansIlinta/X-Plore/api"
	"github.com/YansIlinta/X-Plore/config"
)

func Run(role string, args []string, stdout, stderr io.Writer) int {
	flags := flag.NewFlagSet(role, flag.ContinueOnError)
	flags.SetOutput(stderr)
	path := flags.String("config", "", "配置 JSON 文件")
	check := flags.Bool("check-config", false, "检查配置及已实现的适配器能力，不启动服务")
	if err := flags.Parse(args); err != nil {
		if err == flag.ErrHelp {
			return 0
		}
		return 2
	}
	if flags.NArg() != 0 {
		fmt.Fprintln(stderr, "INVALID_CONFIG: 不接受位置参数")
		return 2
	}
	cfg := config.Default()
	if *path != "" {
		f, err := os.Open(*path)
		if err != nil {
			fmt.Fprintln(stderr, err)
			return 2
		}
		cfg, err = config.Load(f)
		closeErr := f.Close()
		if err != nil {
			fmt.Fprintln(stderr, err)
			return 2
		}
		if closeErr != nil {
			fmt.Fprintln(stderr, closeErr)
			return 2
		}
	}
	if err := config.CheckCapabilities(cfg); err != nil {
		fmt.Fprintln(stderr, err)
		return 2
	}
	if *check {
		fmt.Fprintln(stdout, "配置及适配器能力检查通过；未启动服务。")
		return 0
	}
	fmt.Fprintln(stderr, &api.StatusError{Code: api.CodeUnsupported, Message: role + " 运行时尚未实现（R00 骨架）"})
	return 2
}
