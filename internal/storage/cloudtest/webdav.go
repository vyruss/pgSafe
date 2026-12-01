package cloudtest

import (
	"context"
	"fmt"
	"os"
	"path/filepath"
	"testing"
	"time"

	"github.com/testcontainers/testcontainers-go"
	"github.com/testcontainers/testcontainers-go/wait"
)

// WebDAVEndpoint carries the connection details for the spun-up Apache
// httpd + mod_dav container.
type WebDAVEndpoint struct {
	URL      string // http://host:port/dav, an existing collection
	Username string
	Password string
}

// davConf turns on mod_dav for /usr/local/apache2/htdocs/dav behind Basic
// authentication. mod_dav's defaults refuse PROPFIND Depth: infinity, as
// many production servers do.
const davConf = `DavLockDB /usr/local/apache2/var/DavLock
<Directory "/usr/local/apache2/htdocs/dav">
    Dav On
    AuthType Basic
    AuthName "pgsafe-test"
    AuthUserFile /usr/local/apache2/conf/pgsafe-dav.passwd
    Require valid-user
</Directory>
`

// StartWebDAV launches the official httpd image with mod_dav enabled and a
// known user/password, and returns the endpoint. The container terminates
// when the test ends.
func StartWebDAV(t *testing.T) WebDAVEndpoint {
	t.Helper()
	ctx := context.Background()

	ep := WebDAVEndpoint{Username: "pgsafe", Password: "pgsafe-test-password"}
	conf := filepath.Join(t.TempDir(), "pgsafe-dav.conf")
	if err := os.WriteFile(conf, []byte(davConf), 0o644); err != nil { //nolint:gosec // read by the container's httpd
		t.Fatalf("write dav config: %v", err)
	}
	// The image ships mod_dav and mod_dav_fs commented out; the command
	// loads them, includes davConf, writes the password file and the
	// collection, and starts httpd in the foreground.
	cmd := "sed -i -e 's/^#LoadModule dav_module/LoadModule dav_module/' " +
		"-e 's/^#LoadModule dav_fs_module/LoadModule dav_fs_module/' conf/httpd.conf && " +
		"echo 'Include conf/extra/pgsafe-dav.conf' >> conf/httpd.conf && " +
		"htpasswd -cbB conf/pgsafe-dav.passwd " + ep.Username + " " + ep.Password + " && " +
		"mkdir -p htdocs/dav var && chown www-data:www-data htdocs/dav var && " +
		"exec httpd-foreground"

	const containerPort = "80/tcp"
	c, err := testcontainers.GenericContainer(ctx, testcontainers.GenericContainerRequest{
		ContainerRequest: testcontainers.ContainerRequest{
			Image:        "httpd:2.4.71",
			ExposedPorts: []string{containerPort},
			Files: []testcontainers.ContainerFile{{
				HostFilePath:      conf,
				ContainerFilePath: "/usr/local/apache2/conf/extra/pgsafe-dav.conf",
				FileMode:          0o644,
			}},
			Cmd: []string{"sh", "-c", cmd},
			WaitingFor: wait.ForLog("resuming normal operations").
				WithStartupTimeout(60 * time.Second),
		},
		Started: true,
	})
	if err != nil {
		t.Fatalf("httpd start: %v", err)
	}
	t.Cleanup(func() { _ = c.Terminate(context.Background()) })

	host, err := c.Host(ctx)
	if err != nil {
		t.Fatalf("Host: %v", err)
	}
	port, err := c.MappedPort(ctx, containerPort)
	if err != nil {
		t.Fatalf("MappedPort: %v", err)
	}
	ep.URL = fmt.Sprintf("http://%s:%s/dav", host, port.Port())
	return ep
}
