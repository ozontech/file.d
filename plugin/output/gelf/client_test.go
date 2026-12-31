package gelf

import (
	"testing"

	"github.com/ozontech/file.d/pipeline"
	"github.com/ozontech/file.d/test"
	"github.com/stretchr/testify/require"
)

func TestMaintenanceAfterFailedConnect(t *testing.T) {
	// nothing can listen on port 0, so the connection always fails
	config := &Config{Endpoint: "127.0.0.1:0"}
	test.NewConfig(config, map[string]int{"gomaxprocs": 1, "capacity": 64})

	plugin := &Plugin{}
	plugin.Start(config, test.NewEmptyOutputPluginParams())
	defer plugin.Stop()

	var workerData pipeline.WorkerData
	err := plugin.out(&workerData, pipeline.NewPreparedBatch(nil))
	require.Error(t, err)
	require.Nil(t, workerData.(*data).gelf)

	require.NotPanics(t, func() {
		plugin.maintenance(&workerData)
	})
}
