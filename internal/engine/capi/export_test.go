package capi

// CallbackCount returns how many C callbacks the package has created.
func CallbackCount() int { return int(callbackCount.Load()) }
