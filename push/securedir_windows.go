// Copyright 2026 Denys Vasyliev.
// SPDX-License-Identifier: Apache-2.0

package push

import (
	"fmt"

	"golang.org/x/sys/windows"
)

// secureDir limits the directory holding the join key to the system, the
// administrators and the account the agent runs as. Windows ignores the mode
// given to MkdirAll, and a folder under ProgramData is readable by every
// user.
func secureDir(dir string) error {
	u, err := windows.GetCurrentProcessToken().GetTokenUser()
	if err != nil {
		return fmt.Errorf("read the agent's account: %w", err)
	}
	sd, err := windows.SecurityDescriptorFromString(
		"D:P(A;OICI;FA;;;SY)(A;OICI;FA;;;BA)(A;OICI;FA;;;" + u.User.Sid.String() + ")")
	if err != nil {
		return err
	}
	dacl, _, err := sd.DACL()
	if err != nil {
		return err
	}
	return windows.SetNamedSecurityInfo(dir, windows.SE_FILE_OBJECT,
		windows.DACL_SECURITY_INFORMATION|windows.PROTECTED_DACL_SECURITY_INFORMATION, nil, nil, dacl, nil)
}
