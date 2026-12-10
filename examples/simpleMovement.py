# Make sure to have CoppeliaSim V4.11 (or later) running.
# Do not launch simulation, but run this script

import math
import threading
import numpy as np

import sim
from sim.zmqremoteapi import ZMQRemoteAPI

sims = {}
readyBarrier = threading.Barrier(4)   # main + 3 robot threads
startEvent = threading.Event()

def poseWithZ(pose, z):
    data = pose.data()
    data[2] = z
    return sim.Pose(data)

def rotateAroundAxis(pose, axis, point, angle):
    q = sim.Quaternion.fromaxisangle(axis, angle)
    p = np.asarray(point, dtype=float).reshape(3)
    t = np.asarray(pose.t, dtype=float).reshape(3)
    new_t = p + q.torotation() @ (t - p)
    return sim.Pose(new_t, q @ pose.q)


def moveToPose(rapi, params):
    motion = rapi.module('simMotion').MoveToPose(params)
    motion.run()

def moveToConfig(robotColor, handles, maxVel, maxAccel, maxJerk, targetConf):
    rapi = sims[robotColor]
    currentConf = [h.joint.position for h in handles]
    params = {
        'joints': handles,
        'targetPos': targetConf,
        'maxVel': maxVel,
        'maxAccel': maxAccel,
        'maxJerk': maxJerk,
    }
    motion = rapi.module('simMotion').MoveToConfig(params)
    motion.run()


def blueRobot():
    robotColor = 'blue'
    rapi = ZMQRemoteAPI(name='blueRobot')
    sims[robotColor] = rapi
    self_ = rapi.Object(sim.handle.self)
    self_.setStepping(True)
    scene = rapi.Object(sim.handle.scene)

    jointHandles = [
        scene.getObject('/' + robotColor + 'Robot/joint', {'index': i})
        for i in range(7)
    ]

    vel = 110 * math.pi / 180
    accel = 40 * math.pi / 180
    jerk = 80 * math.pi / 180

    maxVel = [vel, vel, vel, vel, vel, vel, vel]
    maxAccel = [accel, accel, accel, accel, accel, accel, accel]
    maxJerk = [jerk, jerk, jerk, jerk, jerk, jerk, jerk]

    readyBarrier.wait()
    startEvent.wait()

    for _ in range(1):
        targetPos1 = [90 * math.pi / 180, 90 * math.pi / 180,
                      170 * math.pi / 180, -90 * math.pi / 180,
                      90 * math.pi / 180, 90 * math.pi / 180, 0]
        moveToConfig(robotColor, jointHandles, maxVel, maxAccel,
                     maxJerk, targetPos1)

        targetPos2 = [-90 * math.pi / 180, 90 * math.pi / 180,
                      180 * math.pi / 180, -90 * math.pi / 180,
                      90 * math.pi / 180, 90 * math.pi / 180, 0]
        moveToConfig(robotColor, jointHandles, maxVel, maxAccel,
                     maxJerk, targetPos2)

        targetPos3 = [0, 0, 0, 0, 0, 0, 0]
        moveToConfig(robotColor, jointHandles, maxVel, maxAccel,
                     maxJerk, targetPos3)

    self_.setStepping(False)
    rapi.cleanup()


def redRobot():
    robotColor = 'red'
    rapi = ZMQRemoteAPI(name='redRobot')
    sims[robotColor] = rapi
    self_ = rapi.Object(sim.handle.self)
    self_.setStepping(True)
    scene = rapi.Object(sim.handle.scene)

    jointHandles = [
        scene.getObject('/' + robotColor + 'Robot/joint', {'index': i})
        for i in range(7)
    ]

    vel = 110 * math.pi / 180
    accel = 100 * math.pi / 180
    jerk = 200 * math.pi / 180

    maxVel = [vel, vel, vel, vel, vel, vel, vel]
    maxAccel = [accel, accel, accel, accel, accel, accel, accel]
    maxJerk = [jerk, jerk, jerk, jerk, jerk, jerk, jerk]

    readyBarrier.wait()
    startEvent.wait()

    for _ in range(1):
        targetPos1 = [90 * math.pi / 180, 90 * math.pi / 180,
                      170 * math.pi / 180, -90 * math.pi / 180,
                      90 * math.pi / 180, 90 * math.pi / 180, 0]
        moveToConfig(robotColor, jointHandles, maxVel, maxAccel,
                     maxJerk, targetPos1)

        targetPos2 = [-90 * math.pi / 180, 90 * math.pi / 180,
                      180 * math.pi / 180, -90 * math.pi / 180,
                      90 * math.pi / 180, 90 * math.pi / 180, 0]
        moveToConfig(robotColor, jointHandles, maxVel, maxAccel,
                     maxJerk, targetPos2)

        targetPos3 = [0, 0, 0, 0, 0, 0, 0]
        moveToConfig(robotColor, jointHandles, maxVel, maxAccel,
                     maxJerk, targetPos3)

    self_.setStepping(False)
    rapi.cleanup()


def greenRobot():
    robotColor = 'green'
    rapi = ZMQRemoteAPI(name='greenRobot')
    sims[robotColor] = rapi
    self_ = rapi.Object(sim.handle.self)
    self_.setStepping(True)
    scene = rapi.Object(sim.handle.scene)

    target = scene.getObject('/' + robotColor + 'Robot/target')

    vel = 0.5
    accel = 0.1
    jerk = 3

    maxVel = [vel, vel, vel, vel]
    maxAccel = [accel, accel, accel, accel * 10]
    maxJerk = [jerk, jerk, jerk, jerk]

    initTr = target.worldPose

    readyBarrier.wait()
    startEvent.wait()

    for _ in range(1):
        goalTr = poseWithZ(initTr, initTr[2] + 0.2)
        params = {
            'object': target,
            'targetPose': goalTr,
            'maxVel': maxVel,
            'maxAccel': maxAccel,
            'maxJerk': maxJerk,
        }
        moveToPose(rapi, params)

        goalTr = poseWithZ(goalTr, initTr[2])
        params['targetPose'] = goalTr
        moveToPose(rapi, params)

        startTr = target.worldPose
        goalTr = rotateAroundAxis(
            goalTr, [1, 0, 0],
            [startTr[0], startTr[1], startTr[2]],
            90 * math.pi / 180)
        params['targetPose'] = goalTr
        moveToPose(rapi, params)

        params['targetPose'] = initTr
        moveToPose(rapi, params)

    self_.setStepping(False)
    rapi.cleanup()


print('Program started')

# Main connection: load the scene before the worker connections are created.
main = ZMQRemoteAPI(name='main')
mainApp = main.Object(sim.handle.app)
mainApp.loadScene(mainApp.paths.scenes + '/messaging/movementViaRemoteApi.ttt')
mainScene = main.Object(sim.handle.scene)

blueRobotThread = threading.Thread(target=blueRobot)
redRobotThread = threading.Thread(target=redRobot)
greenRobotThread = threading.Thread(target=greenRobot)

blueRobotThread.start()
redRobotThread.start()
greenRobotThread.start()

# Wait until each robot has its own connection and stepping mode set.
readyBarrier.wait()

mainScene.simulation.start()
startEvent.set()

blueRobotThread.join()
redRobotThread.join()
greenRobotThread.join()

mainScene.simulation.stop()
main.cleanup()

print('Program ended')